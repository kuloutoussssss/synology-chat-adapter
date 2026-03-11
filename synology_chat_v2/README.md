# Synology Chat v2 - 增强版

**说明**：这是群晖Chat适配器的独立开发版本，用于实现完整的消息接收功能（文本、图片、音频、视频）。

## 目标

实现群晖Chat的所有消息类型接收，包括：
- ✅ 文本消息
- 🔄 图片消息
- 🔄 音频消息
- 🔄 视频消息
- 🔄 文件消息

## 技术方案

结合使用两种机制：
1. **Outgoing Webhook** - 接收消息通知（获取post_id）
2. **API轮询** - 根据post_id获取完整消息详情（包括文件URL）

## 文件结构

```
synology_chat_v2/
├── README.md          # 说明文档
├── synology_chat_v2.py # 增强版适配器
└── test_v2.py         # 测试脚本
```

## 与原版区别

- **原版** (src/openakita/channels/adapters/synology_chat.py) - 生产代码，保持稳定
- **v2版** (synology_chat_v2/) - 开发代码，实验性功能

## 待实现功能

1. [ ] 获取群晖Chat API的post_id
2. [ ] 实现API轮询获取消息详情
3. [ ] 解析文件URL和信息
4. [ ] 集成到Webhook处理流程
5. [ ] 测试各种消息类型

## 参考信息

- 群晖Chat API: `SYNO.Chat.Post`
- Outgoing Webhook: 只发送文本通知
- 文件上传: `multipart/form-data` (Webhook不转发)
