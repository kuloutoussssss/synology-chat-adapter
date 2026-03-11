"""
Synology Chat 适配器

基于 Webhook 实现:
- Incoming Webhook (推送消息)
- Outgoing Webhook (接收消息)
- 文本消息收发
- HTTP 重试机制
- 会话过期管理
- 健康检查端点

注意: 当前版本仅支持文本消息功能
"""

import asyncio
import concurrent.futures
import json
import logging
import threading
import time
import urllib3
from datetime import datetime
from typing import Any

# 禁用 SSL 警告（群晖使用自签名证书）
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from ..base import ChannelAdapter
from ..types import (
    MessageContent,
    OutgoingMessage,
    UnifiedMessage,
)

logger = logging.getLogger(__name__)

# 延迟导入 httpx
httpx = None


def _import_httpx():
    """延迟导入 httpx 库"""
    global httpx
    if httpx is None:
        try:
            import httpx as hx
            httpx = hx
        except ImportError:
            raise ImportError(
                "httpx not installed. Run: pip install httpx"
            )


class SynologyChatAdapter(ChannelAdapter):
    """
    Synology Chat 适配器

    使用 Incoming Webhook 发送消息，接收 Webhook 消息

    优化特性:
    - HTTP 重试机制（指数退避）
    - 会话过期管理（自动清理）
    - 配置验证（启动时检查）
    - 健康检查端点
    - 增强的错误处理
    """

    channel_name = "synology_chat"

    # HTTP 重试配置
    MAX_RETRIES = 3
    RETRY_BACKOFF_FACTOR = 1.0
    RETRY_STATUS_CODES = [429, 500, 502, 503, 504]
    HTTP_TIMEOUT = 30.0

    # 会话配置
    SESSION_TIMEOUT = 1800  # 30 分钟（秒）
    SESSION_CLEANUP_INTERVAL = 300  # 5 分钟清理一次

    def __init__(self, config: dict):
        """
        初始化 Synology Chat 适配器

        Args:
            config: 配置字典,包含:
                - incoming_webhook_url: Incoming Webhook URL (必需)
                - outgoing_webhook_token: Outgoing Webhook Token (用于验证)
                - webhook_port: Webhook 服务器端口 (默认 5000)
                - webhook_host: Webhook 服务器绑定地址 (默认 0.0.0.0)
                - webhook_path: Webhook 接收路径 (默认 /webhook)
                - session_timeout: 会话超时时间（秒，默认 1800）
                - max_retries: HTTP 重试次数（默认 3）
        """
        super().__init__()
        _import_httpx()

        # 支持多种配置键名（包括当前系统使用的 SYNOLOGY_CHAT_INCOMING_WEBHOOK）
        self.incoming_webhook_url = (
            config.get("incoming_webhook_url") or
            config.get("SYNOLOGY_CHAT_INCOMING_WEBHOOK_URL") or
            config.get("SYNOLOGY_INCOMING_WEBHOOK_URL") or
            config.get("SYNOLOGY_CHAT_INCOMING_WEBHOOK")  # 添加对当前系统配置的支持
        )
        self.outgoing_webhook_token = (
            config.get("outgoing_webhook_token") or
            config.get("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN") or
            config.get("SYNOLOGY_OUTGOING_WEBHOOK_TOKEN")
        )
        self.webhook_port = config.get("webhook_port", 5000)
        self.webhook_host = config.get("webhook_host", "0.0.0.0")
        self.webhook_path = config.get("webhook_path", "/webhook")

        # 会话配置
        self.session_timeout = config.get("session_timeout", self.SESSION_TIMEOUT)
        self.max_retries = config.get("max_retries", self.MAX_RETRIES)

        # 会话管理（添加最后活跃时间）
        self.sessions: dict[str, dict[str, Any]] = {}
        self._webhook_server = None
        self._event_bus = None  # 事件总线（可选）
        self._http_client = None  # HTTP 客户端（连接池）
        self._last_cleanup_time = time.time()  # 上次清理时间
        self._executor = None  # 线程池执行器

        # 统计信息
        self._stats = {
            "messages_sent": 0,
            "messages_received": 0,
            "send_errors": 0,
            "retries": 0,
        }

        # 线程池执行器（用于在同步 Flask 路由中执行异步回调）
        self._executor = None

        logger.info(
            f"[SynologyChat] 初始化: incoming_url配置={bool(self.incoming_webhook_url)}, "
            f"outgoing_token配置={bool(self.outgoing_webhook_token)}, "
            f"session_timeout={self.session_timeout}s, max_retries={self.max_retries}"
        )

        # 验证配置
        self._validate_config()

    def _create_http_client(self):
        """创建带连接池的 HTTP 客户端"""
        if self._http_client is None:
            # 配置连接池
            limits = httpx.Limits(
                max_keepalive_connections=20,
                max_connections=100,
                keepalive_expiry=30.0
            )

            self._http_client = httpx.AsyncClient(
                timeout=self.HTTP_TIMEOUT,
                verify=False,  # 禁用 SSL 验证（群晖自签名证书）
                limits=limits,
                http2=False,  # 群晖可能不支持 HTTP/2
            )
            logger.debug("[SynologyChat] HTTP 客户端已创建（连接池: 20/100）")

        return self._http_client

    def _validate_config(self):
        """验证必需配置（参考 synology-chat-bot-main 实现 stricter 验证）"""
        missing_configs = []

        # Incoming Webhook URL 是必需的
        if not self.incoming_webhook_url:
            missing_configs.append("SYNOLOGY_INCOMING_WEBHOOK_URL")

        # Outgoing Webhook Token 是必需的（参考实现要求）
        if not self.outgoing_webhook_token:
            missing_configs.append("SYNOLOGY_OUTGOING_WEBHOOK_TOKEN")

        if missing_configs:
            logger.error("[SynologyChat] ❌ 缺少必需配置:")
            for config in missing_configs:
                logger.error(f"[SynologyChat]   - {config}")
            logger.error("[SynologyChat] 请在 .env 文件中配置以上参数")
        else:
            logger.info("[SynologyChat] ✅ 配置验证通过")

    def _should_retry(self, status_code: int, attempt: int) -> bool:
        """判断是否应该重试"""
        if attempt >= self.max_retries:
            return False
        return status_code in self.RETRY_STATUS_CODES

    async def _send_with_retry(self, url: str, data: dict[str, Any]) -> bool:
        """
        带重试机制的 HTTP 发送

        Args:
            url: 目标 URL
            data: 请求数据

        Returns:
            是否发送成功
        """
        client = self._create_http_client()
        attempt = 0

        while attempt <= self.max_retries:
            try:
                response = await client.post(url, data=data)
                self._stats["retries"] += attempt  # 记录重试次数

                if response.status_code == 200:
                    logger.debug(f"[SynologyChat] ✅ 消息发送成功 (尝试 {attempt+1} 次)")
                    self._stats["messages_sent"] += 1
                    return True
                elif self._should_retry(response.status_code, attempt):
                    wait_time = self.RETRY_BACKOFF_FACTOR * (2 ** attempt)
                    logger.warning(
                        f"[SynologyChat] ⚠️ 发送失败 (HTTP {response.status_code}), "
                        f"{wait_time:.1f}s 后重试 (尝试 {attempt+1}/{self.max_retries})"
                    )
                    await asyncio.sleep(wait_time)
                    attempt += 1
                else:
                    logger.error(
                        f"[SynologyChat] ❌ 发送失败 (HTTP {response.status_code}), 不再重试"
                    )
                    self._stats["send_errors"] += 1
                    return False

            except Exception as e:
                if attempt >= self.max_retries:
                    logger.error(f"[SynologyChat] ❌ 发送异常: {e}")
                    self._stats["send_errors"] += 1
                    return False

                wait_time = self.RETRY_BACKOFF_FACTOR * (2 ** attempt)
                logger.warning(
                    f"[SynologyChat] ⚠️ 发送异常: {e}, "
                    f"{wait_time:.1f}s 后重试 (尝试 {attempt+1}/{self.max_retries})"
                )
                await asyncio.sleep(wait_time)
                attempt += 1

        return False

    async def send_message(self, message: OutgoingMessage) -> bool:
        """
        发送消息到 Synology Chat

        Args:
            message: 要发送的消息

        Returns:
            是否发送成功
        """
        if not self.incoming_webhook_url:
            logger.error("[SynologyChat] ❌ 无法发送: incoming_webhook_url 未配置")
            return False

        # 构建消息数据
        payload = {
            "text": message.content.text,
        }

        # 获取用户 ID（支持 user_id 或 chat_id 或 metadata.channel_user_id）
        user_id = getattr(message, 'user_id', None) or message.chat_id or message.metadata.get('channel_user_id')

        # 如果有用户ID，指定发送给特定用户
        if user_id:
            payload["user_ids"] = [user_id]

        data = {"payload": json.dumps(payload)}

        logger.info(f"[SynologyChat] 📤 发送消息: {message.content.text[:50]}...")

        success = await self._send_with_retry(self.incoming_webhook_url, data)

        if success:
            logger.info("[SynologyChat] ✅ 消息发送完成")
        else:
            logger.error("[SynologyChat] ❌ 消息发送失败")

        return success

    async def start(self):
        """
        启动适配器

        启动 Webhook 服务器用于接收消息
        """
        if self._webhook_server is not None:
            logger.warning("[SynologyChat] ⚠️ 适配器已启动")
            return

        logger.info("[SynologyChat] 🚀 启动适配器...")

        # 启动 Webhook 服务器（如果配置了 outgoing token）
        if self.outgoing_webhook_token:
            self._start_webhook_server()
        else:
            logger.warning("[SynologyChat] ⚠️ 未配置 outgoing token，仅支持发送消息")

        logger.info("[SynologyChat] ✅ 适配器启动完成")

    def _start_webhook_server(self):
        """启动 Flask Webhook 服务器"""
        try:
            from flask import Flask, request, jsonify

            app = Flask(__name__)

            @app.route(self.webhook_path, methods=["POST"])
            def webhook():
                """处理 Synology Chat 的 Webhook 请求"""
                try:
                    # 调试日志：记录请求内容
                    logger.info(f"[SynologyChat] 📨 收到请求: {request.method} {request.path}")
                    logger.info(f"[SynologyChat] 📋 Headers: {dict(request.headers)}")
                    logger.info(f"[SynologyChat] 📝 Form data: {dict(request.form)}")
                    logger.info(f"[SynologyChat] 📦 JSON data: {request.get_json(silent=True)}")

                    # 验证 token
                    token = request.form.get("token")
                    if token != self.outgoing_webhook_token:
                        logger.warning(f"[SynologyChat] ⚠️ Token 验证失败: {token}")
                        return jsonify({"error": "Invalid token"}), 403

                    # 解析消息（支持两种格式）
                    # 格式1: payload字段包含JSON字符串
                    # 格式2: 直接在form data中包含字段（Synology Chat Outgoing Webhook格式）
                    payload_str = request.form.get("payload")

                    post_id = None
                    thread_id = None

                    if payload_str:
                        # 格式1: payload字段包含JSON字符串
                        payload = json.loads(payload_str)
                        text = payload.get("text", "")
                        user_id = payload.get("user_id", "")
                    else:
                        # 格式2: 直接从form data获取字段（Synology Chat Outgoing Webhook）
                        text = request.form.get("text", "")
                        user_id = request.form.get("user_id", "")
                        username = request.form.get("username", "")
                        post_id = request.form.get("post_id", "")
                        thread_id = request.form.get("thread_id", "")

                        if not text:
                            logger.warning(f"[SynologyChat] ⚠️ Missing text field")
                            return jsonify({"error": "Missing text"}), 400

                        # 如果有用户名但没有用户ID，使用用户名作为标识
                        if not user_id and username:
                            user_id = username

                    if not text:
                        logger.warning(f"[SynologyChat] ⚠️ Empty message")
                        return jsonify({"error": "Empty message"}), 400

                    # 更新会话活跃时间
                    session_id = user_id or "anonymous"
                    self.sessions[session_id] = {
                        "last_active": time.time(),
                        "user_id": user_id,
                    }

                    # 创建统一消息格式
                    message = UnifiedMessage(
                        id=f"synology_{int(time.time())}",
                        channel=self.channel_name,
                        channel_message_id=post_id or "",
                        user_id=user_id,
                        channel_user_id=user_id,
                        chat_id=user_id,
                        chat_type="private",
                        thread_id=thread_id if thread_id else None,
                        content=MessageContent(text=text),
                        timestamp=datetime.now(),
                        raw=request.form.to_dict(),
                    )

                    # 触发消息接收回调（通过_emit_message方法）
                    if self._message_callback:
                        # 在线程池中执行异步回调（避免阻塞 Flask）
                        if self._executor is None:
                            self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)

                        def run_callback():
                            import asyncio
                            asyncio.run(self._emit_message(message))

                        self._executor.submit(run_callback)

                    self._stats["messages_received"] += 1
                    logger.info(f"[SynologyChat] 📥 收到消息: {text[:50]}... (用户: {user_id})")

                    return jsonify({"success": True})

                except json.JSONDecodeError:
                    logger.error("[SynologyChat] ❌ JSON 解析失败")
                    return jsonify({"error": "Invalid JSON"}), 400
                except Exception as e:
                    logger.error(f"[SynologyChat] ❌ Webhook 处理异常: {e}")
                    return jsonify({"error": str(e)}), 500

            @app.route("/health", methods=["GET"])
            def health():
                """健康检查端点"""
                return jsonify({
                    "status": "healthy",
                    "channel": self.channel_name,
                    "messages_sent": self._stats["messages_sent"],
                    "messages_received": self._stats["messages_received"],
                    "send_errors": self._stats["send_errors"],
                })

            @app.route("/test", methods=["GET"])
            def test():
                """测试端点（验证配置）"""
                try:
                    test_result = {
                        "success": False,
                        "incoming_webhook_url": self.incoming_webhook_url,
                        "outgoing_token_configured": bool(self.outgoing_webhook_token),
                    }

                    if not self.incoming_webhook_url:
                        test_result["error"] = "Incoming Webhook URL 未配置"
                        return jsonify(test_result), 400

                    # 发送测试请求
                    test_payload = {"text": "API 连接测试", "user_ids": []}
                    test_data = {"payload": json.dumps(test_payload)}

                    # 使用简单同步请求（非重试）
                    with httpx.Client(timeout=5.0, verify=False) as client:
                        response = client.post(self.incoming_webhook_url, data=test_data)
                        test_result["status_code"] = response.status_code
                        test_result["success"] = response.status_code == 200

                        if not test_result["success"]:
                            test_result["error"] = f"HTTP {response.status_code}"

                    return jsonify(test_result)

                except Exception as e:
                    return jsonify({
                        "success": False,
                        "error": str(e)
                    }), 500

            # 在新线程中运行 Flask
            import threading

            def run_flask():
                app.run(
                    host=self.webhook_host,
                    port=self.webhook_port,
                    threaded=True,
                    use_reloader=False  # 禁用重载器（避免多进程问题）
                )

            flask_thread = threading.Thread(target=run_flask, daemon=True)
            flask_thread.start()

            self._webhook_server = app
            logger.info(
                f"[SynologyChat] 📡 Webhook 服务器启动: "
                f"{self.webhook_host}:{self.webhook_port}{self.webhook_path}"
            )
            logger.info(
                f"[SynologyChat] 🔗 健康检查: http://{self.webhook_host}:{self.webhook_port}/health"
            )
            logger.info(
                f"[SynologyChat] 🧪 配置测试: http://{self.webhook_host}:{self.webhook_port}/test"
            )

        except ImportError as e:
            logger.error(f"[SynologyChat] ❌ 无法启动 Webhook 服务器: {e}")
            logger.error("[SynologyChat]   请安装 Flask: pip install flask")

    async def stop(self):
        """
        停止适配器
        """
        logger.info("[SynologyChat] 🛑 停止适配器...")

        # 关闭 HTTP 客户端
        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None
            logger.debug("[SynologyChat] HTTP 客户端已关闭")

        # 关闭线程池
        if self._executor:
            self._executor.shutdown(wait=False)
            self._executor = None
            logger.debug("[SynologyChat] 线程池已关闭")

        logger.info("[SynologyChat] ✅ 适配器停止完成")

    def _cleanup_sessions(self):
        """清理过期会话"""
        current_time = time.time()
        expired_sessions = []

        for session_id, session_data in self.sessions.items():
            if current_time - session_data["last_active"] > self.session_timeout:
                expired_sessions.append(session_id)

        for session_id in expired_sessions:
            del self.sessions[session_id]

        if expired_sessions:
            logger.debug(f"[SynologyChat] 🧹 清理了 {len(expired_sessions)} 个过期会话")

        self._last_cleanup_time = current_time

    def get_stats(self) -> dict[str, Any]:
        """获取统计信息"""
        # 定期清理会话
        if time.time() - self._last_cleanup_time > self.SESSION_CLEANUP_INTERVAL:
            self._cleanup_sessions()

        return {
            **self._stats,
            "active_sessions": len(self.sessions),
            "incoming_webhook_configured": bool(self.incoming_webhook_url),
            "outgoing_token_configured": bool(self.outgoing_webhook_token),
        }