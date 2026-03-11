"""
Synology Chat 适配器

基于 Webhook 实现:
- Incoming Webhook (推送消息)
- Outgoing Webhook (接收消息)
- 文本/文件收发
- HTTP 重试机制
- 会话过期管理
- 健康检查端点
"""

import asyncio
import concurrent.futures
import json
import logging
import threading
import time
import urllib3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

# 禁用 SSL 警告（群晖使用自签名证书）
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from ..base import ChannelAdapter
from ..types import (
    MediaFile,
    MediaStatus,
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

        # 支持多种配置键名
        self.incoming_webhook_url = (
            config.get("incoming_webhook_url") or
            config.get("SYNOLOGY_CHAT_INCOMING_WEBHOOK_URL") or
            config.get("SYNOLOGY_INCOMING_WEBHOOK_URL")
        )
        self.outgoing_webhook_token = (
            config.get("outgoing_webhook_token") or
            config.get("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN") or
            config.get("SYNOLOGY_OUTGOING_WEBHOOK_TOKEN")
        )
        self.webhook_port = config.get("webhook_port", 5000)
        self.webhook_host = config.get("webhook_host", "0.0.0.0")
        self.webhook_path = config.get("webhook_path", "/webhook")

        # 多媒体功能配置
        self.synology_chat_url = (
            config.get("synology_chat_url") or
            config.get("SYNOLOGY_CHAT_URL") or
            ""
        )
        self.bot_token = (
            config.get("bot_token") or
            config.get("SYNOLOGY_CHAT_BOT_TOKEN") or
            ""
        )

        # 会话配置
        self.session_timeout = config.get("session_timeout", self.SESSION_TIMEOUT)
        self.max_retries = config.get("max_retries", self.MAX_RETRIES)

        # 文件上传配置
        self.max_file_size = 50 * 1024 * 1024  # 50MB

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
            "files_uploaded": 0,
            "files_uploaded_errors": 0,
        }

        # 线程池执行器（用于在同步 Flask 路由中执行异步回调）
        self._executor = None

        logger.info(
            f"[SynologyChat] 初始化: incoming_url配置={bool(self.incoming_webhook_url)}, "
            f"outgoing_token配置={bool(self.outgoing_webhook_token)}, "
            f"synology_chat_url配置={bool(self.synology_chat_url)}, "
            f"bot_token配置={bool(self.bot_token)}, "
            f"session_timeout={self.session_timeout}s, max_retries={self.max_retries}"
        )

        # 验证配置
        self._validate_config()

    def _detect_media_type(self, filename: str, mime_type: str = "") -> str:
        """
        检测媒体类型

        Args:
            filename: 文件名
            mime_type: MIME 类型

        Returns:
            media_type: image/file/video/audio
        """
        # 优先使用 MIME 类型
        if mime_type:
            if mime_type.startswith("image/"):
                return "image"
            elif mime_type.startswith("video/"):
                return "video"
            elif mime_type.startswith("audio/"):
                return "audio"

        # 回退到文件扩展名
        if not filename:
            return "file"

        ext = filename.lower()

        image_exts = ['.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp', '.svg']
        video_exts = ['.mp4', '.avi', '.mov', '.mkv', '.flv', '.webm']
        audio_exts = ['.mp3', '.wav', '.flac', '.aac', '.ogg', '.m4a']

        if any(ext.endswith(e) for e in image_exts):
            return "image"
        elif any(ext.endswith(e) for e in video_exts):
            return "video"
        elif any(ext.endswith(e) for e in audio_exts):
            return "audio"

        return "file"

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

        for attempt in range(1, self.max_retries + 1):
            try:
                response = await client.post(url, data=data)

                # 检查状态码 - 参考实现只判断 HTTP 200 即为成功
                if response.status_code == 200:
                    # 记录响应体用于调试（但不影响成功判断）
                    try:
                        response_text = response.text
                        logger.debug(f"[SynologyChat] 响应体: {response_text}")
                    except:
                        pass
                    return True

                # 判断是否需要重试
                if self._should_retry(response.status_code, attempt):
                    wait_time = self.RETRY_BACKOFF_FACTOR * (2 ** (attempt - 1))
                    logger.warning(
                        f"[SynologyChat] HTTP {response.status_code}, "
                        f"第 {attempt}/{self.max_retries} 次重试, 等待 {wait_time:.1f}s"
                    )
                    self._stats["retries"] += 1
                    await asyncio.sleep(wait_time)
                    continue

                # 不需要重试的错误
                logger.error(f"[SynologyChat] HTTP 错误: {response.status_code}")
                return False

            except httpx.TimeoutException:
                if attempt < self.max_retries:
                    wait_time = self.RETRY_BACKOFF_FACTOR * (2 ** (attempt - 1))
                    logger.warning(f"[SynologyChat] 请求超时, 第 {attempt}/{self.max_retries} 次重试")
                    await asyncio.sleep(wait_time)
                    continue
                logger.error("[SynologyChat] 请求超时（已达到最大重试次数）")
                return False

            except httpx.ConnectError as e:
                logger.error(f"[SynologyChat] 连接失败: {e}")
                logger.error(f"[SynologyChat] 建议: 检查 URL 是否正确和网络连接")
                return False

            except Exception as e:
                logger.error(f"[SynologyChat] 发送失败: {e}")
                return False

        return False

    def _cleanup_expired_sessions(self):
        """清理过期的会话"""
        current_time = time.time()
        if current_time - self._last_cleanup_time < self.SESSION_CLEANUP_INTERVAL:
            return

        expired_users = [
            user_id
            for user_id, session in self.sessions.items()
            if current_time - session.get("last_active", 0) > self.session_timeout
        ]

        if expired_users:
            for user_id in expired_users:
                del self.sessions[user_id]
                logger.debug(f"[SynologyChat] 清理过期会话: {user_id}")

            logger.info(f"[SynologyChat] 清理了 {len(expired_users)} 个过期会话")
            self._last_cleanup_time = current_time

    def _update_session_activity(self, user_id: str):
        """更新会话活跃时间"""
        if user_id in self.sessions:
            self.sessions[user_id]["last_active"] = time.time()
        else:
            self.sessions[user_id] = {
                "user_id": user_id,
                "last_active": time.time(),
                "context": [],
            }

    def get_stats(self) -> dict[str, Any]:
        """获取统计信息"""
        return self._stats.copy()

    def get_health_status(self) -> dict[str, Any]:
        """
        获取健康状态

        Returns:
            健康状态字典
        """
        return {
            "status": "healthy" if self.incoming_webhook_url else "unhealthy",
            "service": "synology_chat_adapter",
            "incoming_webhook_configured": bool(self.incoming_webhook_url),
            "outgoing_token_configured": bool(self.outgoing_webhook_token),
            "webhook_server_running": self._webhook_server is not None,
            "active_sessions": len(self.sessions),
            "stats": self._stats,
            "config": {
                "webhook_host": self.webhook_host,
                "webhook_port": self.webhook_port,
                "webhook_path": self.webhook_path,
                "session_timeout": self.session_timeout,
                "max_retries": self.max_retries,
            },
        }

    async def send_message(self, message: OutgoingMessage) -> str:
        """
        发送消息到 Synology Chat

        Args:
            message: 待发送消息

        Returns:
            消息 ID
        """
        try:
            if not message.content or not message.content.text:
                logger.warning("[SynologyChat] 消息内容为空，跳过发送")
                return ""

            # 解析用户ID（优先从metadata中获取）
            user_id = None
            if message.metadata:
                # Gateway 传递的是 channel_user_id
                user_id = message.metadata.get("channel_user_id") or message.metadata.get("user_id")
            if not user_id:
                user_id = message.chat_id

            # 更新会话活跃时间
            if user_id:
                self._update_session_activity(str(user_id))

            # 发送消息
            success = await self._send_via_incoming_webhook(message)

            if success:
                self._stats["messages_sent"] += 1
                return f"sync_{datetime.now().timestamp()}"
            else:
                self._stats["send_errors"] += 1
                return ""

        except Exception as e:
            self._stats["send_errors"] += 1
            logger.error(f"[SynologyChat] 发送失败: {e}")
            import traceback
            logger.error(f"[SynologyChat] 错误堆栈: {traceback.format_exc()}")
            return ""

    async def _send_via_incoming_webhook(self, message: OutgoingMessage) -> bool:
        """
        通过 Incoming Webhook 发送消息（带重试机制）

        Args:
            message: 待发送消息

        Returns:
            是否发送成功
        """
        if not self.incoming_webhook_url:
            logger.error("[SynologyChat] ❌ Incoming Webhook URL 未配置")
            logger.error("[SynologyChat] 请在 .env 文件中配置: SYNOLOGY_INCOMING_WEBHOOK_URL=your_webhook_url_here")
            return False

        # 解析用户ID（优先从metadata中获取）
        user_id = None
        if message.metadata:
            # Gateway 传递的是 channel_user_id
            user_id = message.metadata.get("channel_user_id") or message.metadata.get("user_id")
        if not user_id:
            user_id = message.chat_id

        # 构建消息数据
        payload = {"text": message.content.text}

        # 如果指定了用户ID，添加到数据中（Bot 模式一对一）
        if user_id:
            try:
                payload["user_ids"] = [int(user_id)]
            except (ValueError, TypeError):
                logger.warning(f"[SynologyChat] 无效的用户ID: {user_id}")

        # 处理附件（增强功能）
        attachment_info = None
        if message.content.images:
            # 优先处理图片
            for img in message.content.images:
                if img.status == MediaStatus.READY and img.url:
                    payload["file_url"] = img.url
                    attachment_info = f"图片: {img.filename}"
                    logger.info(f"[SynologyChat] 📎 发送图片: {img.filename}, URL={img.url[:50]}...")
                    break
        elif message.content.files:
            # 处理文件
            for file in message.content.files:
                if file.status == MediaStatus.READY and file.url:
                    payload["file_url"] = file.url
                    attachment_info = f"文件: {file.filename}"
                    logger.info(f"[SynologyChat] 📎 发送文件: {file.filename}, URL={file.url[:50]}...")
                    break

        try:
            # 使用 data 参数包装 payload（Synology Chat 要求格式）
            data = {"payload": json.dumps(payload)}

            logger.info(f"[SynologyChat] 发送消息到 Incoming Webhook")
            logger.debug(f"[SynologyChat] URL: {self.incoming_webhook_url}")
            logger.debug(f"[SynologyChat] Payload: {payload}")

            # 使用带重试机制的发送
            success = await self._send_with_retry(self.incoming_webhook_url, data)

            if success:
                logger.info(
                    f"[SynologyChat] ✅ 消息发送成功: user_id={user_id}, "
                    f"text={message.content.text[:50]}..."
                )
            else:
                logger.error(f"[SynologyChat] ❌ 消息发送失败: user_id={user_id}")

            return success

        except Exception as e:
            logger.error(f"[SynologyChat] ❌ Incoming Webhook 发送失败: {e}")
            import traceback
            logger.error(f"[SynologyChat] 错误堆栈: {traceback.format_exc()}")
            return False

    def _media_to_attachment(self, media: MediaFile) -> dict[str, Any] | None:
        """
        将媒体文件转换为附件格式

        Args:
            media: 媒体文件

        Returns:
            附件字典
        """
        if media.status != MediaStatus.READY:
            return None

        if media.media_type in ["image", "photo"]:
            return {
                "type": "image",
                "title": media.filename or "图片",
                "url": media.url,
            }
        elif media.media_type == "file":
            return {
                "type": "file",
                "title": media.filename or "文件",
                "url": media.url,
            }
        return None

    async def start(self) -> None:
        """启动 Synology Chat 适配器"""
        logger.info("[SynologyChat] 🚀 启动适配器")

        # 创建 HTTP 客户端
        self._create_http_client()

        # 创建线程池执行器（用于在同步 Flask 路由中执行异步回调）
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="synology_webhook")

        # 启动 Webhook 服务器接收消息
        await self._start_webhook_server()

        logger.info("[SynologyChat] ✅ 适配器启动完成")

    async def _start_webhook_server(self):
        """启动 Webhook 服务器"""
        try:
            from flask import Flask, request, jsonify
            from flask_cors import CORS

            app = Flask(__name__)

            # 配置 CORS（允许跨域访问）
            CORS(app, resources={
                f"/{self.webhook_path.lstrip('/')}": {"origins": "*"},
                "/health": {"origins": "*"},
                "/stats": {"origins": "*"},
                "/": {"origins": "*"}
            })

            # 全局错误处理器
            @app.errorhandler(404)
            def not_found(error):
                """404 错误处理"""
                return jsonify({"error": "Not found", "path": request.path}), 404

            @app.errorhandler(500)
            def internal_error(error):
                """500 错误处理"""
                logger.error(f"[SynologyChat] 服务器内部错误: {error}")
                return jsonify({"error": "Internal server error"}), 500

            @app.errorhandler(Exception)
            def handle_exception(e):
                """全局异常处理"""
                logger.error(f"[SynologyChat] 未处理的异常: {e}")
                import traceback
                logger.error(f"[SynologyChat] 错误堆栈: {traceback.format_exc()}")
                return jsonify({"error": str(e)}), 500

            @app.route(self.webhook_path, methods=["POST"])
            def handle_webhook():
                """处理 Webhook 请求（支持所有消息类型）"""
                try:
                    # 记录请求基本信息
                    logger.info(
                        f"[SynologyChat] 📥 收到Webhook请求: "
                        f"Content-Type={request.content_type}, "
                        f"form数据={len(request.form)}项, "
                        f"files数据={len(request.files)}项"
                    )

                    # 处理表单数据（text, token等）
                    form_data = request.form
                    data = {key: form_data.get(key) for key in form_data}

                    # 处理文件上传（图片、音频、视频、文件）
                    uploaded_files = request.files
                    file_info = None

                    if uploaded_files:
                        # 有文件上传
                        for key in uploaded_files:
                            uploaded_file = uploaded_files[key]
                            logger.info(
                                f"[SynologyChat] 📎 收到文件上传: "
                                f"key={key}, "
                                f"filename={uploaded_file.filename}, "
                                f"content_type={uploaded_file.content_type}"
                            )
                            # TODO: 可以将文件保存到本地或直接处理
                            # 这里暂时记录文件信息，实际文件需要通过URL访问

                    # 如果没有表单数据和文件上传，跳过
                    if not data and not uploaded_files:
                        logger.warning("[SynologyChat] 请求数据为空（无表单数据，无文件上传）")
                        return "OK", 200

                    # 验证 Token（如果配置了）
                    token = data.get("token")
                    if self.outgoing_webhook_token and token != self.outgoing_webhook_token:
                        logger.warning(f"[SynologyChat] ⚠️ Token 验证失败")
                        return "Error", 403

                    # 解析消息基本信息
                    user_id = data.get("user_id")
                    username = data.get("username")
                    text = data.get("text", "")

                    # 解析附件URL（群晖可能发送file_url而不是直接上传文件）
                    file_url = data.get("file_url", "")
                    file_name = data.get("file_name", "")
                    file_type = data.get("file_type", "")  # 群晖可能发送文件类型

                    # 如果既没有文本也没有附件，跳过
                    if not text and not file_url and not uploaded_files:
                        logger.info("[SynologyChat] 空消息，跳过处理")
                        return "OK", 200

                    # 记录接收到的消息详情
                    logger.info(
                        f"[SynologyChat] 📥 收到消息: "
                        f"user={username}({user_id}), "
                        f"text={text[:50] if text else '无'}, "
                        f"file_url={file_url[:50] if file_url else '无'}, "
                        f"file_name={file_name}, "
                        f"uploaded_files={len(uploaded_files)}"
                    )

                    # 更新会话活跃时间
                    if user_id:
                        self._update_session_activity(str(user_id))

                    # 构造消息内容（支持附件）
                    content = MessageContent(text=text)

                    # 处理附件
                    media_files = []
                    media_type = "file"  # 默认类型

                    # 优先处理file_url（群晖可能发送URL而不是直接上传文件）
                    if file_url:
                        # 检测文件类型
                        media_type = self._detect_media_type(file_name)
                        # 将 media_type 映射到 mime_type
                        mime_map = {
                            "image": "image/jpeg",
                            "video": "video/mp4",
                            "audio": "audio/mpeg",
                            "file": "application/octet-stream"
                        }
                        mime_type = mime_map.get(media_type, "application/octet-stream")
                        media_files.append(MediaFile(
                            id=f"recv_{file_name or 'unknown'}",
                            filename=file_name or "未知文件",
                            mime_type=mime_type,
                            url=file_url,
                            status=MediaStatus.READY
                        ))
                        logger.info(
                            f"[SynologyChat] 📎 收到附件(URL): {file_name}, "
                            f"类型={media_type}, URL={file_url[:50]}..."
                        )

                    # 处理直接上传的文件（如果有）
                    if uploaded_files:
                        for key in uploaded_files:
                            uploaded_file = uploaded_files[key]
                            filename = uploaded_file.filename or "unknown"
                            content_type = uploaded_file.content_type or "application/octet-stream"

                            # 检测文件类型
                            media_type = self._detect_media_type(filename, content_type)

                            # 保存文件到临时目录（可选）
                            # temp_path = self._save_uploaded_file(uploaded_file)
                            # file_url = temp_path  # 使用本地路径

                            media_files.append(MediaFile(
                                id=f"upload_{key}",
                                filename=filename,
                                mime_type=content_type,
                                url=f"file://{filename}",  # 标记为直接上传的文件
                                status=MediaStatus.READY
                            ))
                            logger.info(
                                f"[SynologyChat] 📎 收到附件(上传): {filename}, "
                                f"类型={media_type}, MIME={content_type}"
                            )

                    # 添加附件到消息内容
                    if media_files:
                        if media_type == "image":
                            content.images.extend(media_files)
                        else:
                            content.files.extend(media_files)

                    # 构造统一消息
                    from uuid import uuid4
                    unified_msg = UnifiedMessage(
                        id=str(uuid4()),
                        channel="synology_chat",
                        channel_message_id=data.get("post_id", ""),
                        user_id=str(user_id),  # 统一用户 ID
                        channel_user_id=str(user_id),  # 通道用户 ID
                        chat_id=str(user_id),  # 私聊，chat_id = user_id
                        chat_type="private",
                        content=content,
                    )

                    # 调用消息回调（由 Gateway 注册）
                    # Flask 是同步框架，使用线程池执行异步回调
                    if self._message_callback:
                        if self._executor:
                            # 在线程池中执行异步回调（使用 asyncio.run_coroutine_threadsafe）
                            try:
                                # 获取当前运行的事件循环
                                loop = asyncio.get_event_loop()
                                # 在线程池中提交异步任务
                                asyncio.run_coroutine_threadsafe(
                                    self._message_callback(unified_msg),
                                    loop
                                )
                            except RuntimeError:
                                # 如果没有事件循环，创建新线程运行
                                import threading
                                def run_callback():
                                    try:
                                        loop = asyncio.new_event_loop()
                                        asyncio.set_event_loop(loop)
                                        loop.run_until_complete(self._message_callback(unified_msg))
                                    finally:
                                        loop.close()
                                threading.Thread(target=run_callback, daemon=True).start()
                        else:
                            # 降级：直接调用回调（可能阻塞）
                            self._message_callback(unified_msg)
                        self._stats["messages_received"] += 1

                    return "OK", 200

                except Exception as e:
                    import traceback
                    logger.error(f"[SynologyChat] ❌ 处理 Webhook 失败: {e}")
                    logger.error(f"[SynologyChat] 错误堆栈: {traceback.format_exc()}")
                    return "Error", 500

            @app.route("/health", methods=["GET"])
            def health_check():
                """健康检查端点"""
                return jsonify(self.get_health_status())

            @app.route("/stats", methods=["GET"])
            def stats():
                """统计信息端点"""
                return jsonify(self.get_stats())

            @app.route("/", methods=["GET"])
            def root():
                """根路径 - 服务信息"""
                return jsonify({
                    "message": "OpenAkita Synology Chat Adapter",
                    "status": "running",
                    "version": "1.0.0",
                    "webhook_path": self.webhook_path,
                    "active_sessions": len(self.sessions),
                    "endpoints": {
                        "webhook": f"{self.webhook_path} (POST)",
                        "health": "/health (GET)",
                        "stats": "/stats (GET)"
                    }
                })

            @app.route("/api-test", methods=["GET"])
            def api_test():
                """API 连接测试端点"""
                try:
                    import httpx

                    # 测试 Incoming Webhook 连接性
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
                f"[SynologyChat] 💚 健康检查端点: "
                f"http://{self.webhook_host}:{self.webhook_port}/health"
            )
            logger.info(
                f"[SynologyChat] 📊 统计信息端点: "
                f"http://{self.webhook_host}:{self.webhook_port}/stats"
            )
            logger.info(
                f"[SynologyChat] 🧪 API 测试端点: "
                f"http://{self.webhook_host}:{self.webhook_port}/api-test"
            )

        except ImportError as e:
            if "flask_cors" in str(e).lower():
                logger.warning("[SynologyChat] ⚠️ Flask-CORS 未安装,跨域功能不可用")
                logger.warning("[SynologyChat] 建议: pip install flask-cors")
            else:
                logger.warning("[SynologyChat] ⚠️ Flask 未安装,无法启动 Webhook 服务器")
                logger.warning("[SynologyChat] 建议: pip install flask flask-cors")

    async def stop(self) -> None:
        """停止 Synology Chat 适配器"""
        logger.info("[SynologyChat] 🛑 停止适配器")

        # 关闭 HTTP 客户端
        if self._http_client:
            await self._http_client.aclose()
            logger.info("[SynologyChat] HTTP 客户端已关闭")

        # 关闭线程池执行器
        if self._executor:
            self._executor.shutdown(wait=True)
            logger.info("[SynologyChat] 线程池执行器已关闭")

        self._webhook_server = None
        logger.info("[SynologyChat] ✅ 适配器已停止")

    async def download_media(self, url: str, save_path: Path) -> Path:
        """
        下载媒体文件（使用连接池）

        Args:
            url: 媒体文件 URL
            save_path: 保存路径

        Returns:
            本地文件路径
        """
        logger.info(f"[SynologyChat] 下载媒体文件: {url}")
        try:
            client = self._create_http_client()
            response = await client.get(url)
            response.raise_for_status()
            save_path.parent.mkdir(parents=True, exist_ok=True)
            with open(save_path, "wb") as f:
                f.write(response.content)
            logger.info(f"[SynologyChat] ✅ 媒体文件下载成功: {save_path}")
            return save_path
        except Exception as e:
            logger.error(f"[SynologyChat] ❌ 下载媒体文件失败: {e}")
            raise

    async def upload_media(self, path: Path, mime_type: str) -> MediaFile:
        """
        上传媒体文件到 Synology Chat

        Args:
            path: 本地文件路径
            mime_type: MIME 类型

        Returns:
            上传后的媒体文件信息
        """
        logger.info(f"[SynologyChat] 上传媒体文件: {path}, MIME={mime_type}")

        # 检查配置
        if not self.synology_chat_url or not self.bot_token:
            logger.warning("[SynologyChat] ⚠️ 未配置 synology_chat_url 或 bot_token，无法上传文件")
            logger.warning("[SynologyChat] 返回本地路径作为降级方案")
            # 降级：返回本地路径
            import mimetypes
            media_file = MediaFile(
                id=f"local_{path.name}",
                filename=path.name,
                mime_type=mime_type or mimetypes.guess_type(str(path))[0] or "application/octet-stream",
                url=str(path),
                status=MediaStatus.READY
            )
            return media_file

        try:
            # 验证文件存在
            if not path.exists():
                raise FileNotFoundError(f"文件不存在: {path}")

            # 读取文件内容
            with open(path, "rb") as f:
                file_data = f.read()

            # 获取文件大小
            file_size = len(file_data)
            if file_size > self.max_file_size:
                raise ValueError(
                    f"文件过大: {file_size / 1024 / 1024:.2f}MB "
                    f"(最大 {self.max_file_size / 1024 / 1024}MB)"
                )

            # 判断媒体类型
            media_type = self._detect_media_type(path.name, mime_type)

            # 构造上传 URL
            # 从 incoming_webhook_url 提取基础 URL
            base_url = self.incoming_webhook_url.split('/webapi/')[0] if '/webapi/' in self.incoming_webhook_url else self.synology_chat_url
            upload_url = (
                f"{base_url}"
                f"/webapi/entry.cgi?"
                f"api=SYNO.Chat.External&"
                f"method=upload&"
                f"version=2&"
                f"token={self.bot_token}"
            )

            logger.info(
                f"[SynologyChat] 正在上传文件: {path.name} "
                f"({file_size} bytes, 类型={media_type})"
            )

            # 发送上传请求
            async with self._http_client.post(
                upload_url,
                files={"file": (path.name, file_data, mime_type)},
                timeout=60.0
            ) as resp:
                if resp.status_code != 200:
                    error_text = await resp.aread()
                    raise Exception(
                        f"上传失败: HTTP {resp.status_code}\n"
                        f"响应: {error_text.decode('utf-8', errors='ignore')}"
                    )

                result = resp.json()

                # 检查 API 响应
                if result.get("success"):
                    file_url = result["data"]["url"]
                    file_id = result["data"].get("file_id", "")

                    logger.info(f"[SynologyChat] ✅ 上传成功: {path.name} -> {file_url}")
                    self._stats["files_uploaded"] += 1

                    # 映射 media_type 到 mime_type
                    mime_map = {
                        "image": "image/jpeg",
                        "video": "video/mp4",
                        "audio": "audio/mpeg",
                        "file": "application/octet-stream"
                    }
                    mime_type = mime_map.get(media_type, mime_type) if "/" not in media_type else media_type

                    return MediaFile(
                        id=file_id or f"upload_{path.name}",
                        filename=path.name,
                        mime_type=mime_type,
                        url=file_url,
                        file_id=file_id,
                        status=MediaStatus.READY
                    )
                else:
                    error_msg = result.get("error", {}).get("message", "未知错误")
                    error_code = result.get("error", {}).get("code", "")
                    logger.error(
                        f"[SynologyChat] ❌ 上传失败: {error_msg} (code: {error_code})"
                    )
                    raise Exception(f"Synology Chat 上传失败: {error_msg}")

        except FileNotFoundError as e:
            logger.error(f"[SynologyChat] ❌ 文件不存在: {e}")
            self._stats["files_uploaded_errors"] += 1
            raise
        except ValueError as e:
            logger.error(f"[SynologyChat] ❌ 文件大小超限: {e}")
            self._stats["files_uploaded_errors"] += 1
            raise
        except Exception as e:
            logger.error(f"[SynologyChat] ❌ 上传媒体失败: {e}")
            self._stats["files_uploaded_errors"] += 1
            # 返回错误状态的 MediaFile
            import mimetypes
            mime_type_str = mime_type or mimetypes.guess_type(str(path))[0] or "application/octet-stream"
            return MediaFile(
                id=f"error_{path.name}",
                filename=path.name,
                mime_type=mime_type_str,
                url="",
                status=MediaStatus.FAILED
            )

    def _get_session_id(self, user_id: str) -> str:
        """获取或创建用户会话 ID"""
        if user_id not in self.sessions:
            self.sessions[user_id] = {
                "user_id": user_id,
                "last_active": time.time(),
                "context": [],
            }
        return user_id

    def get_session(self, user_id: str) -> dict[str, Any]:
        """获取用户会话"""
        return self.sessions.get(user_id, {})

    def update_session_context(self, user_id: str, context: list[dict[str, Any]]):
        """更新会话上下文"""
        if user_id in self.sessions:
            self.sessions[user_id]["context"] = context
            self.sessions[user_id]["last_active"] = time.time()
