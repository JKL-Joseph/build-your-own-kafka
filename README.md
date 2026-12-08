基于 C++ 实现的 Kafka Broker 简化版本，支持部分 Kafka API
通过 TCP 接收客户端请求，完成协议解析、业务处理和响应构造，并采用多线程模型并发处理客户端连接
主要涉及到以下方面：
1、Kafka 二进制协议解析：理解并实现一套基于二进制协议的序列化与反序列化机制
   实现 Kafka Request Header、Response Header 的解析与构造。
   实现不同 API 的请求体和响应体解析。
   处理定长整数、变长整数、Compact Array、Compact String、Nullable 字段等编码格式。
   通过 Decoder 和数据结构封装，将底层字节流解析与上层 API 业务逻辑分离。
2、TCP 网络编程与请求处理
   TCP Socket 创建、绑定、监听和连接接收。
   使用 recv、send 完成客户端请求接收与响应发送。
   处理 TCP 字节流传输中的不完整读取问题。
   根据 Kafka 请求头中的消息长度确定请求边界。
   通过多线程实现多个客户端连接的并发处理。
3、多线程并发模型
   使用多线程处理多个客户端连接。
   将客户端连接处理与请求解析、业务处理组织成相对独立的执行流程。
4、Broker 数据管理与持久化：网络请求到 Broker 内部数据模型，再到磁盘持久化的完整处理链路
   Topic 与 UUID 的映射管理。
   Partition 元数据管理。
   通过文件系统组织 Topic 和 Partition 对应的日志文件。
   实现 Produce 请求的数据写入。
   通过日志文件读取消息数据，为 Fetch 请求提供数据。
5、服务端架构与模块划分
   Decoder：底层协议解析。
   Data：协议数据结构。
   API Handler：不同 API 的业务处理。
   Metadata Manager：Topic、Partition 元数据管理。
   Server：网络连接与请求分发。

改进TODO：
很明显，从网络架构上来说，多线程模型不是通用的办法。
可以引入通用的 状态机 + 事件驱动模型 来改进该项目。
假设按照这个方向改进，需要做如下处理
   1、引入状态管理层
   2、重构原有代码
   3、使用poll/epoll监听

具体来说，定义每一个客户端的状态struct。
然后改动原有的recv_all和send_all函数，因为原有实现是基于阻塞IO的
若改为非阻塞，则不能边从tcp读取边解析，需要一次性读取完整的字节数量，然后再解析（原有实现将这两混在了一起）
这里明显出现分层，一个是tcp读取层，一个是解析层
同时也对应客户端的两个状态：等待读取完整字节，解析现有字节
最后用epoll/poll监听多个客户端
一旦监听到对应事件，就进入事件循环，按照客户端对应状态进行处理
然后再次持续监听

[![progress-banner](https://backend.codecrafters.io/progress/kafka/bf74cfbd-573c-47f2-8244-8fbf783064a6)](https://app.codecrafters.io/users/JKL-Joseph?r=2qF)

This is a starting point for C++ solutions to the
["Build Your Own Kafka" Challenge](https://codecrafters.io/challenges/kafka).

In this challenge, you'll build a toy Kafka clone that's capable of accepting
and responding to ApiVersions & Fetch API requests. You'll also learn about
encoding and decoding messages using the Kafka wire protocol. You'll also learn
about handling the network protocol, event loops, TCP sockets and more.

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Passing the first stage

The entry point for your Kafka implementation is in `src/main.cpp`. Study and
uncomment the relevant code, and then run the command below to execute the tests
on our servers:

```sh
codecrafters submit
```

That's all!

# Stage 2 & beyond

Note: This section is for stages 2 and beyond.

1. Ensure you have `cmake` installed locally
1. Run `./your_program.sh` to run your Kafka broker, which is implemented in
   `src/main.cpp`.
1. Run `codecrafters submit` to submit your solution to CodeCrafters. Test
   output will be streamed to your terminal.


