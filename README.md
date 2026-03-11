# Synology Chat Adapter - 独立开发版本

## 项目结构
```
synology-chat-adapter/
├── channels/           # 通道基础模块
│   ├── __init__.py
│   ├── base.py       # ChannelAdapter 基类
│   └── types.py      # UnifiedMessage 等数据模型
├── synology_chat.py   # Synology Chat 适配器主文件
├── run_synology_server.py  # 服务器启动示例
├── test_synology_send.py    # 消息发送测试
├── requirements.txt  # Python 依赖
└── README.md        # 本文件
```

## 快速开始

### 1. 安装依赖
```bash
pip install -r requirements.txt
```

### 2. 配置环境变量
创建 `.env` 文件，配置 Synology Chat 信息：
```bash
SYNOLOGY_INCOMING_URL=https://your-nas-url/webhook
SYNOLOGY_OUTGOING_TOKEN=your-token
SYNOLOGY_BOT_TOKEN=your-bot-token
```

### 3. 运行服务器
```bash
python run_synology_server.py
```

服务器将启动在 http://0.0.0.0:5000

### 4. 测试消息发送
```bash
python test_synology_send.py
```

## 功能特性

- ✅ 支持接收 Synology Chat Webhook 消息
- ✅ 支持发送消息到用户/频道
- ✅ 支持交互式按钮（Incoming Webhook）
- ✅ 支持自动会话管理（30分钟超时）
- ✅ 支持健康检查端点 `/health`
- ✅ 支持 JSON 和 form-data 两种 Webhook 格式
- ✅ 集成 MessageGateway 消息网关

## API 端点

- `POST /webhook` - 接收 Synology Chat Outgoing Webhook
- `GET /health` - 健康检查
- `GET /test` - 配置测试
- `GET /stats` - 统计信息

## 配置说明

### 环境变量
- `SYNOLOGY_INCOMING_URL` - Synology Chat Incoming Webhook URL
- `SYNOLOGY_OUTGOING_TOKEN` - Outgoing Webhook 验证 Token
- `SYNOLOGY_BOT_TOKEN` - Bot 模式 Token（可选）
- `SESSION_TIMEOUT` - 会话超时时间（秒，默认1800）

### Synology Chat 配置
1. 在群晖 Chat 中创建 Incoming Webhook
2. 复制 Webhook URL 到 `SYNOLOGY_INCOMING_URL`
3. 配置 Outgoing Webhook 指向服务器地址
4. 复制 Token 到 `SYNOLOGY_OUTGOING_TOKEN`

## 开发说明

这是一个独立开发版本，从 OpenAkita 项目中提取的 Synology Chat 适配器模块。

核心文件：
- `synology_chat.py` - 适配器实现，包含 Flask 路由和消息处理逻辑
- `channels/base.py` - ChannelAdapter 基类，提供消息发送回调机制
- `channels/types.py` - UnifiedMessage 数据模型，跨通道消息标准

可以独立开发测试新功能，成熟后再合并回主项目。

## 许可证

MIT License（继承自 OpenAkita 项目）
