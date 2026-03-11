"""
测试 Synology Chat 适配器发送消息
"""
import asyncio
import os
from dotenv import load_dotenv
from pathlib import Path

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent
import sys
sys.path.insert(0, str(project_root / "src"))

from src.openakita.channels.adapters import SynologyChatAdapter
from src.openakita.channels.types import OutgoingMessage, MessageContent


async def test_send_message():
    """测试发送消息到群晖 Chat"""
    load_dotenv()

    print("=" * 60)
    print("Synology Chat 适配器 - 发送消息测试")
    print("=" * 60)
    print()

    # 配置
    config = {
        "incoming_webhook_url": os.getenv("SYNOLOGY_CHAT_INCOMING_WEBHOOK", ""),
        "outgoing_webhook_token": os.getenv("SYNOLOGY_CHAT_OUTGOING_WEBHOOK_TOKEN", ""),
        "webhook_port": 5000,
        "webhook_host": "0.0.0.0",
        "webhook_path": "/webhook",
        "session_timeout": 1800,
        "max_retries": 3,
    }

    # 检查配置
    if not config["incoming_webhook_url"]:
        print("❌ 错误: 未配置 SYNOLOGY_CHAT_INCOMING_WEBHOOK")
        return

    print(f"[1] 配置信息:")
    print(f"    Incoming Webhook: {config['incoming_webhook_url'][:80]}...")
    print(f"    Outgoing Token: {'已配置' if config['outgoing_webhook_token'] else '未配置'}")
    print()

    # 创建适配器
    print("[2] 创建适配器...")
    try:
        adapter = SynologyChatAdapter(config=config)
        print("✓ 适配器创建成功")
    except Exception as e:
        print(f"❌ 适配器创建失败: {e}")
        return
    print()

    # 测试用户 ID（从 .env 或手动输入）
    user_id = os.getenv("SYNOLOGY_TEST_USER_ID", "4")
    print(f"[3] 测试用户 ID: {user_id}")
    print()

    # 测试消息内容
    test_messages = [
        "这是一条来自 OpenAkita 的测试消息",
        "测试消息 2: 时间戳 " + str(asyncio.get_event_loop().time()),
        "🎉 测试 emoji 支持",
    ]

    print("[4] 发送测试消息...")
    print()

    for idx, text in enumerate(test_messages, 1):
        print(f"发送消息 {idx}/{len(test_messages)}: {text[:40]}...")

        message = OutgoingMessage(
            chat_id=user_id,
            content=MessageContent(text=text),
            metadata={"channel_user_id": user_id}
        )

        try:
            message_id = await adapter.send_message(message)
            if message_id:
                print(f"  ✓ 发送成功 (消息ID: {message_id})")
            else:
                print(f"  ✗ 发送失败 (返回空ID)")
        except Exception as e:
            print(f"  ✗ 发送异常: {e}")
            import traceback
            print(f"  错误堆栈: {traceback.format_exc()}")

        print()

    # 显示统计信息
    print("[5] 统计信息:")
    stats = adapter.get_stats()
    for key, value in stats.items():
        print(f"    {key}: {value}")
    print()

    print("=" * 60)
    print("测试完成")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(test_send_message())
