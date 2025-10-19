<template>
  <div class="app">
    <div class="msg-list">
      <div class="msg-item" v-for="(msg) in dataSource" :class="{'msg-item--self':msg.role==='self'}">{{
          msg.data
        }}
      </div>
    </div>
    <div class="comment">
      <input v-model="msg">
      <button @click="handleSend">发送</button>
    </div>
  </div>
</template>
<script setup>
import {ref} from "vue";
import SSEClient from "./EventSource/sse.js";

let msg = ref('');
let dataSource = ref([]);

function handleSend() {
  dataSource.value.push({
    type: "text",
    role: "self",
    data: msg.value,
  })
  const sseClient = new SSEClient(`http://127.0.0.1:8090/events`, {}, {
    method: "POST",
    body: JSON.stringify({
      msg: msg.value,
    }),
    headers: {
      "Content-Type": "application/json",
    },
  });
  // 监听消息事件
  sseClient.on('message', (res) => {
    console.log('收到消息:', res);
    if(res.data.data === "end") {
      sseClient.disconnect();
      return;
    }
    const currMessage = dataSource.value.find((msg) => msg.convId === res.data.convId);
    if(currMessage) {
      currMessage.data += res.data.data;
    } else {
      dataSource.value.push(res.data);
    }
  });

  // 监听错误事件
  sseClient.on('error', (error) => {
    console.error('SSE错误:', error);
    sseClient.disconnect();
  });

  // 监听连接关闭事件
  sseClient.on('close', (error) => {
    console.log('SSE连接已关闭');
  });
}
</script>

<style scoped lang="scss">
.msg-list {
  box-sizing: border-box;
  overflow: auto;
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  width: 100%;
  height: 500px;
  padding: 10px;
  background: #efefef;

  .msg-item {
    border: 1px solid #ddd;
    border-radius: 100px;
    padding: 0 10px;
    margin-bottom: 10px;
    background: red;
    color: #fff;

    &--self {
      align-self: flex-end;
      background: blue;
    }
  }
}
</style>
