"""
持续运行的 Synology Chat 适配器服务器测试
支持文本、图片、音频收发功能
"""
import asyncio
import logging
import sys
from pathlib import Path
from dotenv import load_dotenv

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root / "src"))

# 设置日志级别
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

from src.openakita.channels.adapters import SynologyChatAdapter
from src.openakita.channels.types import OutgoingMessage, MessageContent, MediaFile, MediaStatus


async def main():
    """主函数 - 持续运行服务器"""
    load_dotenv()

    # 配置
    config = {
        "incoming_webhook_url": os.getenv("SYNOLOGY_CHAT_INCOMING_WEBHOOK", ""),
        "outgoing_webhook_token": os.getenv("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN", ""),
        "synology_chat_url": os.getenv("SYNOLOGY_CHAT_URL", ""),
        "bot_token": os.getenv("SYNOLOGY_CHAT_BOT_TOKEN", ""),
        "webhook_port": 5000,
        "webhook_host": "0.0.0.0",
        "webhook_path": "/webhook",
        "session_timeout": 1800,
        "max_retries": 3,
    }

    print("=" * 60)
    print("Synology Chat 适配器 - 持续运行模式")
    print("=" * 60)
    print()

    # 创建适配器
    print("[1] 创建适配器...")
    adapter = SynologyChatAdapter(config=config)
    print()

    # 启动适配器（Flask 服务器会在后台运行）
    print("[2] 启动适配器...")
    await adapter.start()
    print()

    # 显示端点信息
    print("[3] 服务端点信息:")
    print(f"   Webhook: http://localhost:5000/webhook (POST)")
    print(f"   健康检查: http://localhost:5000/health (GET)")
    print(f"   统计信息: http://localhost:5000/stats (GET)")
    print(f"   API 测试: http://localhost:5000/api-test (GET)")
    print(f"   根路径: http://localhost:5000/ (GET)")
    print()

    # 消息回调 - 显示接收到的消息详情
    async def message_callback(msg):
        print(f"\n{'=' * 60}")
        print(f"[收到消息]")
        print(f"{'=' * 60}")
        print(f"用户ID: {msg.user_id}")
        print(f"消息ID: {msg.id}")
        print(f"文本内容: {msg.content.text or '(无)'}")
        
        # 显示附件信息
        if msg.content.images:
            print(f"\n图片附件 ({len(msg.content.images)} 个):")
            for idx, img in enumerate(msg.content.images, 1):
                print(f"  [{idx}] {img.filename}")
                print(f"      URL: {img.url}")
                print(f"      MIME: {img.mime_type}")
        
        if msg.content.files:
            print(f"\n文件附件 ({len(msg.content.files)} 个):")
            for idx, file in enumerate(msg.content.files, 1):
                print(f"  [{idx}] {file.filename}")
                print(f"      URL: {file.url}")
                print(f"      MIME: {file.mime_type}")
        
        print(f"{'=' * 60}\n")

    adapter.on_message_received = message_callback

    print("\n[4] 服务器已启动，等待消息...")
    print("    按 Ctrl+C 停止服务器")
    print()

    # 定期清理过期会话
    async def cleanup_task():
        while True:
            await asyncio.sleep(60)  # 每分钟检查一次
            adapter._cleanup_expired_sessions()

    # 启动清理任务
    asyncio.create_task(cleanup_task())

    # 持续运行
    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("\n\n[停止中] 正在关闭服务器...")
        await adapter.stop()
        print("[完成] 服务器已停止")


if __name__ == "__main__":
    import os
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n程序已退出")
