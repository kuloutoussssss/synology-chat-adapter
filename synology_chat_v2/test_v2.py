"""
Synology Chat v2 增强版测试
结合 Outgoing Webhook + API 轮询获取完整消息详情
"""
import asyncio
import logging
import os
import sys
from pathlib import Path
from dotenv import load_dotenv
import requests
from urllib3.exceptions import InsecureRequestWarning

# 禁用 SSL 警告
import urllib3
urllib3.disable_warnings(InsecureRequestWarning)

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root / "src"))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SynologyChatV2:
    """群晖Chat v2 增强版适配器"""

    def __init__(self, config):
        self.synology_url = config.get("synology_chat_url")
        self.bot_token = config.get("bot_token")
        self.user_session_token = config.get("user_session_token")  # 用户 Session Token
        self.incoming_webhook_url = config.get("incoming_webhook_url")
        self.outgoing_webhook_token = config.get("outgoing_webhook_token")

        logger.info(f"[SynologyChatV2] 初始化完成")
        logger.info(f"  群晖URL: {self.synology_url}")
        logger.info(f"  Bot Token: {'已配置' if self.bot_token else '未配置'}")
        logger.info(f"  用户 Session Token: {'已配置' if self.user_session_token else '未配置'}")
    
    def fetch_post_details(self, post_id: int, channel_id: int = None) -> dict:
        """
        通过群晖API获取消息详情（包括文件信息）

        Args:
            post_id: 消息ID
            channel_id: 频道ID（可选）

        Returns:
            消息详情字典
        """
        if not self.synology_url:
            logger.error("[SynologyChatV2] 群晖URL未配置")
            return None

        # 构造API请求URL
        url = f"{self.synology_url}/webapi/entry.cgi"

        # 优先使用用户 Session Token（如果有）
        if self.user_session_token:
            logger.info(f"[SynologyChatV2] 使用用户 Session Token 获取消息详情")

            # 尝试不同的 API 和参数组合
            attempts = [
                # 方式1: SYNO.Chat.Post.get (version=5)
                {
                    "params": {
                        "api": "SYNO.Chat.Post",
                        "method": "get",
                        "version": "5",
                        "post_id": post_id
                    },
                    "description": "SYNO.Chat.Post.get (v5)"
                },
                # 方式2: SYNO.Chat.Post.get (version=2)
                {
                    "params": {
                        "api": "SYNO.Chat.Post",
                        "method": "get",
                        "version": "2",
                        "post_id": post_id
                    },
                    "description": "SYNO.Chat.Post.get (v2)"
                },
                # 方式3: SYNO.Chat.Post.list (获取频道消息列表)
                {
                    "params": {
                        "api": "SYNO.Chat.Post",
                        "method": "list",
                        "version": "5",
                        "channel_id": channel_id if channel_id else 16
                    },
                    "description": "SYNO.Chat.Post.list (频道消息列表)"
                },
                # 方式4: 直接使用 ID 参数名
                {
                    "params": {
                        "api": "SYNO.Chat.Post",
                        "method": "get",
                        "version": "5",
                        "id": post_id
                    },
                    "description": "SYNO.Chat.Post.get (使用 id 参数)"
                },
            ]

            headers = {"X-SYNO-TOKEN": self.user_session_token}

            for attempt in attempts:
                try:
                    params = attempt["params"]
                    logger.info(f"[SynologyChatV2] 尝试 {attempt['description']}: {params}")

                    response = requests.get(
                        url,
                        params=params,
                        headers=headers,
                        verify=False,
                        timeout=10
                    )

                    logger.info(f"[SynologyChatV2] API响应状态: {response.status_code}")
                    logger.info(f"[SynologyChatV2] API响应内容: {response.text}")

                    if response.status_code == 200:
                        result = response.json()
                        if result.get("success"):
                            data = result.get("data", {})
                            logger.info(f"[SynologyChatV2] ✅ 获取成功（{attempt['description']}）")

                            # 如果是 list 方法，从列表中找到对应的消息
                            if attempt['description'].startswith("SYNO.Chat.Post.list"):
                                posts = data.get("posts", [])
                                if isinstance(posts, list):
                                    for post in posts:
                                        if post.get("post_id") == post_id:
                                            return post
                                    logger.warning(f"[SynologyChatV2] 在列表中未找到 post_id={post_id}")
                                    return None
                            else:
                                return data
                        else:
                            error = result.get("error", {})
                            error_code = error.get("code", "unknown")
                            logger.warning(f"[SynologyChatV2] {attempt['description']} 失败: code={error_code}")
                    else:
                        logger.warning(f"[SynologyChatV2] {attempt['description']} HTTP错误: {response.status_code}")

                except Exception as e:
                    logger.warning(f"[SynologyChatV2] {attempt['description']} 异常: {e}")

            # 所有方式都失败，继续尝试 Bot Token
            logger.info(f"[SynologyChatV2] 用户 Session Token 所有尝试失败，回退到 Bot Token")

        # 如果用户 Session Token 失败或未配置，尝试使用 Bot Token
        if not self.bot_token:
            logger.error("[SynologyChatV2] Bot Token未配置，无法尝试备用方案")
            return None

        logger.info(f"[SynologyChatV2] 回退到 Bot Token 方式")

        attempts = [
            {
                "params": {
                    "api": "SYNO.Chat.Post",
                    "method": "get",
                    "version": "5",
                    "post_id": post_id,
                    "token": self.bot_token
                },
                "description": "Bot Token (参数)"
            },
            {
                "params": {
                    "api": "SYNO.Chat.Post",
                    "method": "get",
                    "version": "5",
                    "post_id": post_id
                },
                "headers": {"X-SYNO-TOKEN": self.bot_token},
                "description": "Bot Token (Header)"
            }
        ]

        for attempt in attempts:
            try:
                params = attempt["params"]
                headers = attempt.get("headers", {})

                if channel_id:
                    params["channel_id"] = channel_id

                logger.info(f"[SynologyChatV2] 尝试 {attempt['description']}: post_id={post_id}")

                response = requests.get(
                    url,
                    params=params,
                    headers=headers,
                    verify=False,
                    timeout=10
                )

                if response.status_code == 200:
                    result = response.json()
                    if result.get("success"):
                        data = result.get("data", {})
                        logger.info(f"[SynologyChatV2] ✅ 获取消息详情成功 ({attempt['description']})")
                        return data
                    else:
                        logger.warning(f"[SynologyChatV2] {attempt['description']} 失败")
                else:
                    logger.warning(f"[SynologyChatV2] {attempt['description']} HTTP错误: {response.status_code}")

            except Exception as e:
                logger.warning(f"[SynologyChatV2] {attempt['description']} 异常: {e}")
                continue

        logger.error(f"[SynologyChatV2] ❌ 所有API调用方式均失败，post_id={post_id}")
        return None
    
    def parse_message_with_file(self, post_data: dict) -> dict:
        """
        解析消息数据，提取文本和文件信息
        
        Args:
            post_data: 群晖API返回的消息数据
        
        Returns:
            解析后的消息信息
        """
        if not post_data:
            return None
        
        result = {
            "post_id": post_data.get("post_id"),
            "channel_id": post_data.get("channel_id"),
            "creator_id": post_data.get("creator_id"),
            "message": post_data.get("message", ""),
            "type": post_data.get("type", "text"),
            "file_info": None
        }
        
        # 检查是否包含文件
        file_props = post_data.get("file_props", {})
        if file_props:
            result["file_info"] = {
                "name": file_props.get("name"),
                "size": file_props.get("size"),
                "type": file_props.get("type"),
                "is_image": file_props.get("is_image", False),
                "is_voice_msg": file_props.get("is_voice_msg", False),
                "source": file_props.get("source"),
                "url": None  # 需要单独构造下载URL
            }
            
            # 如果是图片，获取尺寸信息
            if file_props.get("image"):
                result["file_info"]["image_props"] = {
                    "width": file_props["image"].get("width"),
                    "height": file_props["image"].get("height")
                }
            
            logger.info(
                f"[SynologyChatV2] 📎 检测到文件: "
                f"{result['file_info']['name']}, "
                f"类型={result['file_info']['type']}, "
                f"大小={result['file_info']['size']} bytes"
            )
        
        return result
    
    def construct_file_url(self, post_id: int, file_name: str) -> str:
        """
        构造文件下载URL
        
        Args:
            post_id: 消息ID
            file_name: 文件名
        
        Returns:
            文件下载URL
        """
        # 根据群晖API文档构造下载URL
        url = (
            f"{self.synology_url}/webapi/entry.cgi"
            f"?api=SYNO.Chat.Upload&method=download&version=2"
            f"&post_id={post_id}"
            f"&filename={file_name}"
            f"&token={self.bot_token}"
        )
        return url


async def test_webhook_receiver():
    """测试 Webhook 接收功能"""
    # 加载 .env 文件
    load_dotenv()

    # 从环境变量读取配置
    config = {
        "synology_chat_url": os.getenv("SYNOLOGY_CHAT_URL", "https://192.168.74.10:5001"),
        "outgoing_webhook_token": os.getenv("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN", "")
    }

    print("\n" + "=" * 80)
    print("Synology Chat Webhook 接收测试")
    print("=" * 80)
    print("\n功能说明:")
    print("  通过 Outgoing Webhook 接收群晖 Chat 发送的所有类型消息")
    print("\n配置:")
    print(f"  群晖URL: {config['synology_chat_url']}")
    print(f"  Webhook Token: {'已配置' if config['outgoing_webhook_token'] else '未配置'}")
    print("\n使用方法:")
    print("  1. 配置群晖Chat的Outgoing Webhook发送到: http://<你的IP>:5000/webhook")
    print(f"  2. Webhook Token: {config['outgoing_webhook_token']}")
    print("  3. 发送消息、图片、音频等，查看接收日志")
    print("=" * 80 + "\n")

    # 启动 Flask Webhook 服务器
    from flask import Flask, request, jsonify

    app = Flask(__name__)

    @app.route('/webhook', methods=['POST'])
    def handle_webhook():
        """处理群晖Chat的Outgoing Webhook"""
        data = request.form.to_dict()

        logger.info("=" * 60)
        logger.info("📨 收到 Outgoing Webhook 消息")
        logger.info("=" * 60)
        logger.info(f"User ID: {data.get('user_id')}")
        logger.info(f"Username: {data.get('username')}")
        logger.info(f"Text: {data.get('text', '(无)')}")
        logger.info(f"Post ID: {data.get('post_id', '(无)')}")
        logger.info(f"Channel ID: {data.get('channel_id', '(无)')}")

        # 检查文件上传
        if request.files:
            logger.info(f"📎 包含文件上传: {len(request.files)} 个文件")
            for field_name, file in request.files.items():
                logger.info(f"  - {field_name}: {file.filename}, Content-Type: {file.content_type}")

        return "OK"

    @app.route('/health', methods=['GET'])
    def health_check():
        """健康检查端点"""
        return jsonify({
            "status": "running",
            "service": "Synology Chat Webhook Receiver"
        })

    # 启动服务器
    host = "0.0.0.0"
    port = 5000
    logger.info(f"🚀 Webhook 服务器启动: http://{host}:{port}")
    logger.info(f"📌 Webhook 端点: http://{host}:{port}/webhook")
    logger.info(f"💚 健康检查: http://{host}:{port}/health")
    logger.info("=" * 80)
    logger.info("等待群晖 Chat 发送消息...")
    logger.info("=" * 80 + "\n")

    app.run(host=host, port=port, debug=True)


async def test_api_polling():
    """测试 API 轮询功能（使用用户 Session Token）"""
    load_dotenv()

    # 从环境变量读取配置
    incoming_webhook_url = os.getenv("SYNOLOGY_CHAT_INCOMING_WEBHOOK", "")
    # 从 URL 中提取 token (格式: ...token="xxxxx")
    bot_token_from_url = ""
    if incoming_webhook_url and 'token=' in incoming_webhook_url:
        import urllib.parse
        parsed = urllib.parse.urlparse(incoming_webhook_url)
        params = urllib.parse.parse_qs(parsed.query)
        token_param = params.get('token', [''])[0]
        bot_token_from_url = token_param.strip('"')

    config = {
        "synology_chat_url": os.getenv("SYNOLOGY_CHAT_URL", "https://192.168.74.10:5001"),
        "bot_token": os.getenv("SYNOLOGY_CHAT_BOT_TOKEN") or bot_token_from_url,
        "user_session_token": os.getenv("SYNOLOGY_CHAT_USER_SESSION_TOKEN", ""),  # 用户 Session Token
        "incoming_webhook_url": incoming_webhook_url,
        "outgoing_webhook_token": os.getenv("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN", "")
    }

    adapter = SynologyChatV2(config)

    print("\n" + "=" * 80)
    print("Synology Chat API 轮询测试（使用用户 Session Token）")
    print("=" * 80)
    print("\n功能说明:")
    print("  通过群晖 API 获取完整消息详情（包括文件信息）")
    print("\n配置:")
    print(f"  用户 Session Token: {'已配置' if config['user_session_token'] else '未配置'}")
    print(f"  Bot Token: {'已配置' if config['bot_token'] else '未配置'}")
    print("\n注意:")
    print("  ✅ 用户 Session Token 可以获取完整消息详情（包括文件）")
    print("  ⚠️ Token 有效期取决于群晖登录会话")
    print("=" * 80 + "\n")

    # 测试：获取消息详情（使用之前测试的post_id）
    test_post_id = 68719476882  # 从之前的响应中获取的post_id
    test_channel_id = 16

    print(f"[测试] 获取消息详情: post_id={test_post_id}")
    post_data = adapter.fetch_post_details(test_post_id, test_channel_id)

    if post_data:
        print("\n✅ 成功获取消息详情")
        print(f"  Post ID: {post_data.get('post_id')}")
        print(f"  Channel ID: {post_data.get('channel_id')}")
        print(f"  Creator ID: {post_data.get('creator_id')}")
        print(f"  Message: {post_data.get('message', '(无)')}")
        print(f"  Type: {post_data.get('type')}")

        # 解析文件信息
        parsed = adapter.parse_message_with_file(post_data)
        if parsed and parsed["file_info"]:
            file_info = parsed["file_info"]
            print(f"\n📎 文件信息:")
            print(f"  文件名: {file_info['name']}")
            print(f"  大小: {file_info['size']} bytes")
            print(f"  类型: {file_info['type']}")
            print(f"  是图片: {file_info['is_image']}")
            print(f"  是语音: {file_info['is_voice_msg']}")
            print(f"  来源: {file_info['source']}")

            if file_info.get("image_props"):
                print(f"  图片尺寸: {file_info['image_props']['width']}x{file_info['image_props']['height']}")

            # 构造下载URL
            download_url = adapter.construct_file_url(test_post_id, file_info['name'])
            print(f"  下载URL: {download_url}")
    else:
        print("\n❌ 获取消息详情失败")
        print("\n可能的原因:")
        print("  1. user_session_token 未配置或已过期")
        print("  2. post_id 或 channel_id 错误")
        print("  3. 消息已被删除")
        print("  4. API权限不足")


if __name__ == "__main__":
    import sys
    import io

    # 设置 UTF-8 编码输出（Windows 兼容）
    if sys.platform == "win32":
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
        sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8')

    if len(sys.argv) > 1 and sys.argv[1] == "--api":
        asyncio.run(test_api_polling())
    else:
        asyncio.run(test_webhook_receiver())
