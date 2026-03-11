# Synology Chat Adapter

> ⚠️ **重要提示**
> - 本项目仅用于学习和研究目的
> - 使用前请确保遵守相关法律法规和平台服务条款
> - 请勿用于任何商业用途或非法用途
> - 作者不对使用本项目产生的任何后果负责

## 免责声明

本项目是一个独立的 Synology Chat 适配器开发版本，自用 OpenAkita 项目中提取和重构。本项目仅用于学习交流和技术研究。

**使用本项目的风险由用户自行承担**。作者不对因使用本项目而导致的任何直接或间接损失负责。在使用本项目之前，请确保：
1. 遵守 Synology Chat 的服务条款和使用规范
2. 保护好敏感信息（如 Token、API 密钥等），不要上传到公开仓库
3. 在生产环境使用前进行充分的安全审查

## 安全注意事项

⚠️ **敏感信息处理**：
- `.env` 文件包含敏感配置，已添加到 `.gitignore`，不会被提交到 Git
- 上传代码前请确保已删除所有真实的 Token、URL、密钥等敏感信息
- 推荐使用环境变量或密钥管理服务管理敏感配置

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

> ⚠️ **安全提示**：请勿将包含真实 Token 或 URL 的 `.env` 文件提交到 Git 或公开仓库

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

这是一个独立开发版本，从 自用OpenAkita 项目中提取的 Synology Chat 适配器模块。

核心文件：
- `synology_chat.py` - 适配器实现，包含 Flask 路由和消息处理逻辑
- `channels/base.py` - ChannelAdapter 基类，提供消息发送回调机制
- `channels/types.py` - UnifiedMessage 数据模型，跨通道消息标准

可以独立开发测试新功能，成熟后再合并回主项目。

## 许可证

MIT License

Copyright (c) 2026 Synology Chat Adapter Contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

---

本项目部分代码自用适配 [OpenAkita](https://github.com/openakita/openakita) 项目，遵循 MIT 许可证开源。

## 贡献

欢迎提交 Issue 和 Pull Request！

## 联系方式

如有问题或建议，请通过 GitHub Issues 联系。
