import {MEventSource} from "./EventSource";
import "./fetch-polyfill";
new EventSource()
export default class SSEClient {
  /**
   * 构造函数
   * @param {string} url - SSE服务端URL
   * @param {Object} options - 配置选项
   * @param {Object} requestOptions - 请求配置
   */
  constructor(url, options = {}, requestOptions = {}) {
    // 默认配置
    const defaultOptions = {
      withCredentials: true,
      headers: {},
      retryInterval: 3000,
      maxRetries: 3,
      heartbeatTimeout: 45000,
      autoConnect: true,
    };

    this.url = url;
    this.options = {...defaultOptions, ...options};
    this.eventSource = null;
    this.retryCount = 0;
    this.isConnected = false;
    this.heartbeatTimer = null;
    this.lastMessageTime = null;
    this.requestOptions = requestOptions;

    // 事件处理器存储
    this.handlers = {
      open: [],
      message: [],
      error: [],
      close: []
    };

    // 自定义事件处理器
    this.customHandlers = {};

    // 自动连接
    if(this.options.autoConnect) {
      this.connect();
    }
  }

  /**
   * 建立SSE连接
   */
  connect() {
    if(this.isConnected) {
      this._triggerEvent('error', new Error('SSE连接已建立'));
      return;
    }

    try {
      // 创建EventSource实例
      this.eventSource = new MEventSource(this.url, {
        withCredentials: this.options.withCredentials,
      }, this.requestOptions);

      // 监听打开事件
      this.eventSource.onopen = (event) => {
        this.isConnected = true;
        this.retryCount = 0;
        this._startHeartbeatCheck();
        this._triggerEvent('open', event);
      };

      // 监听消息事件
      this.eventSource.onmessage = (event) => {
        this.lastMessageTime = Date.now();
        let data = event.data;

        // 尝试解析JSON数据
        try {
          data = JSON.parse(event.data);
        } catch (e) {
          // 保持为原始文本
        }

        this._triggerEvent('message', {data, event});
      };

      // 监听错误事件
      this.eventSource.onerror = (event) => {
        // 错误处理与重连逻辑
        if(this.eventSource.readyState === MEventSource.CLOSED) {
          this.isConnected = false;
          this._stopHeartbeatCheck();
          // 自动重连
          if(this.retryCount < this.options.maxRetries) {
            this.retryCount++;
            setTimeout(() => this.connect(), this.options.retryInterval);
          } else {
            this._triggerEvent('close', new Error('超过最大重试次数'));
          }
        } else {
          this._triggerEvent('error', event);
        }
      };

    } catch (error) {
      this._triggerEvent('error', error);
    }
  }

  /**
   * 断开SSE连接
   */
  disconnect() {
    if(this.eventSource) {
      this.eventSource.close();
      this.eventSource = null;
      this._triggerEvent('close', null);
    }
    this.isConnected = false;
    this._stopHeartbeatCheck();
  }

  /**
   * 添加事件监听器
   * @param {string} eventName - 事件名称
   * @param {Function} handler - 事件处理函数
   */
  on(eventName, handler) {
    if(this.handlers[eventName]) {
      this.handlers[eventName].push(handler);
    } else {
      // 自定义事件
      if(!this.customHandlers[eventName]) {
        this.customHandlers[eventName] = [];

        // 如果已连接，需要立即设置监听
        if(this.isConnected && this.eventSource) {
          this.eventSource.addEventListener(eventName, (event) => {
            let data = event.data;
            try {
              data = JSON.parse(event.data);
            } catch (e) {
              console.log(e);
            }

            this._triggerCustomEvent(eventName, {data, event});
          });
        }
      }
      this.customHandlers[eventName].push(handler);
    }

    return this;
  }

  /**
   * 移除事件监听器
   * @param {string} eventName - 事件名称
   * @param {Function} handler - 事件处理函数
   */
  off(eventName, handler) {
    if(this.handlers[eventName]) {
      this.handlers[eventName] = this.handlers[eventName].filter(h => h !== handler);
    } else if(this.customHandlers[eventName]) {
      this.customHandlers[eventName] = this.customHandlers[eventName].filter(h => h !== handler);
    }

    return this;
  }

  /**
   * 触发事件
   * @param {string} eventName - 事件名称
   * @param {*} data - 事件数据
   * @private
   */
  _triggerEvent(eventName, data) {
    if(this.handlers[eventName]) {
      this.handlers[eventName].forEach(handler => {
        try {
          handler(data);
        } catch (error) {
          console.error(`Error in ${eventName} handler:`, error);
        }
      });
    }
  }

  /**
   * 触发自定义事件
   * @param {string} eventName - 事件名称
   * @param {*} data - 事件数据
   * @private
   */
  _triggerCustomEvent(eventName, data) {
    if(this.customHandlers[eventName]) {
      this.customHandlers[eventName].forEach(handler => {
        try {
          handler(data);
        } catch (error) {
          console.error(`Error in custom event ${eventName} handler:`, error);
        }
      });
    }
  }

  /**
   * 开始心跳检测
   * @private
   */
  _startHeartbeatCheck() {
    this.lastMessageTime = Date.now();

    if(this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
    }

    this.heartbeatTimer = setInterval(() => {
      if(Date.now() - this.lastMessageTime > this.options.heartbeatTimeout) {
        this._triggerEvent('error', new Error('心跳超时，连接可能已断开'));
        this.disconnect();

        // 尝试重连
        if(this.retryCount < this.options.maxRetries) {
          this.retryCount++;
          setTimeout(() => this.connect(), this.options.retryInterval);
        }
      }
    }, this.options.heartbeatTimeout / 2);
  }

  /**
   * 停止心跳检测
   * @private
   */
  _stopHeartbeatCheck() {
    if(this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  /**
   * 获取连接状态
   * @returns {boolean} 是否已连接
   */
  getIsConnected() {
    return this.isConnected;
  }

  /**
   * 获取重试次数
   * @returns {number} 当前重试次数
   */
  getRetryCount() {
    return this.retryCount;
  }
}
