import express from "express";
import cors from "cors";

const app = express();
const PORT = 8090;

// 中间件
app.use(cors({
  origin: 'http://localhost:5173',
  methods: 'GET,HEAD,PUT,PATCH,POST,DELETE',
  preflightContinue: false,
  optionsSuccessStatus: 200,
  credentials: true,
}));
app.use(express.json());
// EventSource 路由
app.post('/events', async (req, res) => {
  const convId = Date.now();
  // 设置 SSE 头
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
  });
  // 发送初始连接消息
  res.write(`data:${JSON.stringify({type: "text", data: `你好：${req.body.msg}，你的幸运数字为：`,convId})}\n\n`);
  await Promise.all(Array.from({length: 10}, async () => {
    const randomValue = Math.floor(Math.random() * 1000);
    await new Promise(resolve => setTimeout(resolve, randomValue));
    res.write(`data:${JSON.stringify({id: Date.now(), type: "text", data: randomValue, convId})}\n\n`);
  }))
  res.write(`data:${JSON.stringify({id: Date.now(), type: "text", data: "end", convId})}\n\n`);
  // 客户端断开连接时清理
  req.on('close', () => {
    console.log('客户端断开连接');
  });
});

// 启动服务器
app.listen(PORT, () => {
  console.log(`EventSource 服务器运行在 http://localhost:${PORT}`);
});
