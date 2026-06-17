#!/usr/bin/env python3
"""
HTTP/2 协议栈演示程序

本程序演示了 HTTP/2 的核心概念:
1. 帧的编解码
2. 流的多路复用与状态机
3. HPACK 头部压缩
4. 流量控制
5. 优先级与依赖树
6. 连接管理与设置协商
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from http2 import (
    HTTP2Connection, ConnectionState,
    StreamState, FrameType, FrameFlag, ErrorCode, SettingType,
    DataFrame, HeadersFrame, SettingsFrame, PingFrame,
    HPackEncoder, HPackDecoder, HuffmanEncoder, HuffmanDecoder,
    PriorityTree, StreamManager, FrameDecoder, FrameEncoder,
    DEFAULT_INITIAL_WINDOW_SIZE,
)


def section(title: str):
    print("\n" + "=" * 60)
    print(f"  {title}")
    print("=" * 60)


def demo_frame_codec():
    section("一、帧编解码 (Frame Codec)")

    print("\nHTTP/2 将所有通信拆分为二进制帧。每个帧有 9 字节的头部:")
    print("  - Length (3 bytes): 帧负载长度")
    print("  - Type (1 byte): 帧类型")
    print("  - Flags (1 byte): 标志位")
    print("  - Stream ID (4 bytes): 流 ID (最高位保留)")
    print("  - Payload: 帧负载数据")

    print("\n--- 帧类型 ---")
    for ftype in FrameType:
        print(f"  {ftype.value:02X} - {ftype.name}")

    print("\n--- 编码示例: DATA 帧 ---")
    data_frame = DataFrame(
        stream_id=1,
        flags=FrameFlag.END_STREAM,
        data=b"Hello, HTTP/2!",
    )
    encoded = data_frame.to_bytes()
    print(f"  原始数据: {data_frame.data}")
    print(f"  编码后 ({len(encoded)} 字节): {encoded.hex()}")
    print(f"  帧类型: {FrameType(encoded[3]).name}")
    print(f"  标志位: END_STREAM = {bool(encoded[4] & 0x1)}")
    print(f"  流 ID: {int.from_bytes(encoded[5:9], 'big') & 0x7FFFFFFF}")

    print("\n--- 解码示例 ---")
    decoder = FrameDecoder()
    frames = decoder.feed(encoded)
    decoded = frames[0]
    print(f"  解码后的帧类型: {type(decoded).__name__}")
    print(f"  流 ID: {decoded.stream_id}")
    print(f"  数据: {decoded.data}")
    print(f"  END_STREAM: {decoded.end_stream}")

    print("\n--- HEADERS 帧 (带优先级) ---")
    headers_frame = HeadersFrame(
        stream_id=3,
        flags=FrameFlag.END_HEADERS | FrameFlag.PRIORITY,
        data=b"\x82\x86\x84",
        exclusive=False,
        stream_dependency=0,
        weight=32,
    )
    encoded_h = headers_frame.to_bytes()
    print(f"  编码后 ({len(encoded_h)} 字节): {encoded_h.hex()}")
    print(f"  优先级标志: {bool(encoded_h[4] & 0x20)}")
    print(f"  权重: {headers_frame.weight}")

    print("\n--- SETTINGS 帧 ---")
    settings = SettingsFrame(
        stream_id=0,
        flags=FrameFlag.NONE,
        settings={
            SettingType.HEADER_TABLE_SIZE: 4096,
            SettingType.INITIAL_WINDOW_SIZE: 65535,
            SettingType.MAX_FRAME_SIZE: 16384,
        },
    )
    encoded_s = settings.to_bytes()
    print(f"  设置项数: {len(settings.settings)}")
    print(f"  编码后 ({len(encoded_s)} 字节): {encoded_s.hex()}")


def demo_hpack():
    section("二、HPACK 头部压缩")

    print("\nHPACK 使用三种技术压缩 HTTP 头部:")
    print("  1. 静态表: 预定义的常见头部")
    print("  2. 动态表: 连接过程中积累的头部")
    print("  3. 霍夫曼编码: 对字符串字面量进行压缩")

    print("\n--- 静态表示例 ---")
    static_headers = [
        (":method", "GET"),
        (":scheme", "https"),
        (":path", "/"),
        (":authority", "example.com"),
    ]
    print("  头部列表:")
    for name, value in static_headers:
        print(f"    {name}: {value}")

    encoder = HPackEncoder()
    encoded = encoder.encode_headers(static_headers)
    print(f"\n  编码后 ({len(encoded)} 字节): {encoded.hex()}")

    decoder = HPackDecoder()
    decoded = decoder.decode(encoded)
    print(f"  解码后 ({len(decoded)} 个头部):")
    for name, value in decoded:
        print(f"    {name}: {value}")

    raw_size = sum(len(n.encode()) + len(v.encode()) + 2 for n, v in static_headers)
    ratio = (1 - len(encoded) / raw_size) * 100
    print(f"\n  原始大小: {raw_size} 字节")
    print(f"  压缩后: {len(encoded)} 字节")
    print(f"  压缩率: {ratio:.1f}%")

    print("\n--- 动态表效果 ---")
    print("  第二次编码相同头部，由于动态表的存在，体积更小:")
    encoded2 = encoder.encode_headers(static_headers)
    print(f"  第二次编码大小: {len(encoded2)} 字节")
    print(f"  动态表条目数: {len(encoder.dynamic_table)}")
    print(f"  动态表大小: {encoder.dynamic_table.current_size} 字节")

    print("\n--- 霍夫曼编码 ---")
    test_str = "text/html,application/xhtml+xml,application/xml;q=0.9"
    print(f"  原始字符串: {test_str}")
    huff_encoded = HuffmanEncoder.encode(test_str.encode())
    print(f"  霍夫曼编码后 ({len(huff_encoded)} 字节): {huff_encoded.hex()}")
    huff_decoded = HuffmanDecoder.decode(huff_encoded).decode()
    print(f"  解码后: {huff_decoded}")
    print(f"  压缩率: {(1 - len(huff_encoded) / len(test_str)) * 100:.1f}%")


def demo_stream_state_machine():
    section("三、流状态机 (Stream State Machine)")

    print("\nHTTP/2 每个流都有自己的状态机:")
    print("  IDLE: 初始状态")
    print("  RESERVED: 预留状态 (推送承诺)")
    print("  OPEN: 打开状态，可双向传输")
    print("  HALF_CLOSED_LOCAL: 本端关闭，远端仍可发送")
    print("  HALF_CLOSED_REMOTE: 远端关闭，本端仍可发送")
    print("  CLOSED: 关闭状态")

    print("\n--- 客户端流生命周期 ---")
    from http2.stream import StreamStateMachine

    sm = StreamStateMachine(stream_id=1)
    print(f"  初始状态: {sm.state.name}")

    print("\n  发送 HEADERS (打开流):")
    sm.send_headers()
    print(f"  -> {sm.state.name}")

    print("\n  发送 DATA:")
    sm.send_data()
    print(f"  -> {sm.state.name}")

    print("\n  接收 DATA (END_STREAM):")
    sm.receive_data(end_stream=True)
    print(f"  -> {sm.state.name}")

    print("\n--- 完整的请求-响应周期 ---")
    sm2 = StreamStateMachine(stream_id=3)
    print(f"\n  初始: {sm2.state.name}")

    sm2.send_headers(end_stream=True)
    print(f"  客户端发送 HEADERS+END_STREAM -> {sm2.state.name}")

    sm2.receive_headers()
    print(f"  服务端响应 HEADERS -> {sm2.state.name}")

    sm2.receive_data(end_stream=True)
    print(f"  服务端发送 DATA+END_STREAM -> {sm2.state.name}")

    print("\n--- RST_STREAM 立即关闭 ---")
    sm3 = StreamStateMachine(stream_id=5)
    sm3.send_headers()
    print(f"  打开流: {sm3.state.name}")
    sm3.send_rst_stream()
    print(f"  发送 RST_STREAM -> {sm3.state.name}")


def demo_multiplexing():
    section("四、多路复用 (Multiplexing)")

    print("\nHTTP/2 在单个 TCP 连接上并发传输多个流。")
    print("帧可以在不同流之间交错发送，避免了 HTTP/1.1 的队头阻塞。")

    print("\n--- 流交错示例 ---")
    print("  时间轴上的帧序列:")
    print("    Stream 1: [HEADERS] -> [DATA 1] -> [DATA 2] -> [END]")
    print("    Stream 3:          [HEADERS] -> [DATA 1] -> [END]")
    print("    Stream 5:                            [HEADERS] -> [END]")
    print("  ")
    print("  实际传输顺序 (交错):")
    print("    1. Stream 1 HEADERS")
    print("    2. Stream 1 DATA 1")
    print("    3. Stream 3 HEADERS")
    print("    4. Stream 1 DATA 2")
    print("    5. Stream 3 DATA 1")
    print("    6. Stream 5 HEADERS")
    print("    7. Stream 1 END")
    print("    8. Stream 3 END")
    print("    9. Stream 5 END")

    print("\n--- 队头阻塞对比 ---")
    print("  HTTP/1.1 (队头阻塞):")
    print("    [请求1等待响应] [请求2等待...] [请求3等待...]")
    print("    请求2必须等请求1完成，即使数据已就绪")
    print("")
    print("  HTTP/2 (流级阻塞):")
    print("    [流1...] [流2...] [流3...]")
    print("    各流独立，一个流的丢包只影响该流")

    print("\n--- StreamManager 演示 ---")
    sm = StreamManager(is_client=True)

    s1 = sm.create_stream(1)
    s3 = sm.create_stream(3)
    s5 = sm.create_stream(5)

    print(f"  创建的流: {[s.stream_id for s in [s1, s3, s5]]}")
    print(f"  活跃流数量: {sm.get_active_stream_count()}")
    print(f"  下一个流 ID: {sm.get_next_stream_id()}")

    s1.state_machine.close()
    print(f"  关闭流 1 后活跃数: {sm.get_active_stream_count()}")


def demo_flow_control():
    section("五、流量控制 (Flow Control)")

    print("\nHTTP/2 使用滑动窗口进行流量控制:")
    print("  - 连接级窗口: 控制整个连接的流量")
    print("  - 流级窗口: 控制单个流的流量")
    print("  - 只有 DATA 帧受流量控制")
    print("  - 接收方通过 WINDOW_UPDATE 帧通告窗口增量")

    print("\n--- 初始窗口大小 ---")
    print(f"  默认初始窗口大小: {DEFAULT_INITIAL_WINDOW_SIZE} 字节")
    print(f"  可通过 SETTINGS_INITIAL_WINDOW_SIZE 修改")

    print("\n--- 流量控制器演示 ---")
    from http2.flow_control import FlowController

    fc = FlowController(initial_window_size=65535)

    print(f"  连接窗口: {fc.connection_window}")

    fc.init_stream(1)
    fc.init_stream(3)
    print(f"  流 1 窗口: {fc.get_stream_window(1)}")
    print(f"  流 3 窗口: {fc.get_stream_window(3)}")

    print(f"\n  发送 1000 字节 (流 1):")
    sent = fc.consume_send_window(1, 1000)
    print(f"    实际发送: {sent} 字节")
    print(f"    连接窗口剩余: {fc.connection_window}")
    print(f"    流 1 窗口剩余: {fc.get_stream_window(1)}")

    print(f"\n  接收 WINDOW_UPDATE (流 1, +500):")
    fc.update_stream_window(1, 500)
    print(f"    流 1 窗口: {fc.get_stream_window(1)}")

    print(f"\n  接收 WINDOW_UPDATE (连接级, +1000):")
    fc.update_connection_window(1000)
    print(f"    连接窗口: {fc.connection_window}")

    print("\n--- 两级流量控制 ---")
    print("  发送数据需要同时满足:")
    print("    1. 流级窗口足够")
    print("    2. 连接级窗口足够")
    print("  任一窗口耗尽都不能发送")
    print("  这样既保护单条流，也保护整个连接")


def demo_priority():
    section("六、优先级与依赖树 (Priority & Dependency Tree)")

    print("\nHTTP/2 允许流之间建立依赖关系并设置权重:")
    print("  - 权重 (1-256): 决定兄弟节点之间的资源分配比例")
    print("  - 依赖关系: 父流优先于子流获得资源")
    print("  - 独占标志: 该流成为父节点的唯一子节点")

    print("\n--- 依赖树示例 ---")
    tree = PriorityTree()

    tree.add_stream(1, dependency=0, weight=100)
    tree.add_stream(3, dependency=0, weight=50)
    tree.add_stream(5, dependency=1, weight=200)
    tree.add_stream(7, dependency=1, weight=100)

    print("  树结构:")
    print("    [根节点]")
    print("     ├── 流 1 (权重 100)")
    print("     │   ├── 流 5 (权重 200)")
    print("     │   └── 流 7 (权重 100)")
    print("     └── 流 3 (权重 50)")

    print("\n  资源分配计算:")
    print("    流 1 和 流 3 是兄弟:")
    print(f"      流 1 获得: {100/(100+50):.1%} 根资源")
    print(f"      流 3 获得: {50/(100+50):.1%} 根资源")
    print("    流 5 和 流 7 是兄弟 (共享流 1 的资源):")
    print(f"      流 5 获得: {200/(200+100):.1%} × 66.7% = {200/300*100/150*100:.1f}% 总资源")
    print(f"      流 7 获得: {100/(200+100):.1%} × 66.7% = {100/300*100/150*100:.1f}% 总资源")

    print("\n--- 发送顺序计算 ---")
    active_streams = [1, 3, 5, 7]
    order = tree.compute_send_order(active_streams)
    print(f"  活跃流: {active_streams}")
    print(f"  按优先级排序: {order}")

    print("\n--- 独占 (Exclusive) 示例 ---")
    tree2 = PriorityTree()
    tree2.add_stream(1, dependency=0, weight=16)
    tree2.add_stream(3, dependency=0, weight=16)
    tree2.add_stream(5, dependency=0, weight=16)
    print("  初始: 流 1, 3, 5 都是根节点的子节点")

    tree2.add_stream(7, dependency=0, weight=16, exclusive=True)
    print("  添加流 7 (独占根节点):")
    print("    流 7 成为根节点的唯一子节点")
    print("    流 1, 3, 5 成为流 7 的子节点")
    children_of_7 = tree2.get_children(7)
    print(f"    流 7 的子节点: {sorted(children_of_7)}")


def demo_connection_management():
    section("七、连接管理 (Connection Management)")

    print("\nHTTP/2 连接通过 SETTINGS 帧协商参数:")
    print("  - 连接前言 (Client Magic): PRI * HTTP/2.0\\r\\n\\r\\nSM\\r\\n\\r\\n")
    print("  - SETTINGS 帧: 协商连接参数")
    print("  - SETTINGS ACK: 确认收到设置")
    print("  - GOAWAY 帧: 优雅关闭连接")

    print("\n--- 连接建立流程 ---")
    print("  客户端:")
    print("    1. 发送连接前言 (Magic)")
    print("    2. 发送 SETTINGS 帧 (本地设置)")
    print("    3. 等待 SETTINGS ACK")
    print("  服务端:")
    print("    1. 接收连接前言")
    print("    2. 接收 SETTINGS 帧")
    print("    3. 发送 SETTINGS ACK")
    print("    4. 发送 SETTINGS 帧 (本地设置)")
    print("    5. 等待 SETTINGS ACK")

    print("\n--- 设置参数 ---")
    settings = [
        ("SETTINGS_HEADER_TABLE_SIZE", "动态表最大大小 (默认 4096)"),
        ("SETTINGS_ENABLE_PUSH", "是否启用服务器推送 (默认 1)"),
        ("SETTINGS_MAX_CONCURRENT_STREAMS", "最大并发流数"),
        ("SETTINGS_INITIAL_WINDOW_SIZE", "初始窗口大小 (默认 65535)"),
        ("SETTINGS_MAX_FRAME_SIZE", "最大帧大小 (默认 16384)"),
        ("SETTINGS_MAX_HEADER_LIST_SIZE", "最大头部列表大小"),
    ]
    for name, desc in settings:
        print(f"  {name}: {desc}")

    print("\n--- 模拟客户端-服务端交互 ---")
    client = HTTP2Connection(is_client=True)
    server = HTTP2Connection(is_client=False)

    print("  客户端发起连接...")
    client.initiate_connection()
    client_data = client.get_data_to_send()
    print(f"  客户端发送: {len(client_data)} 字节")
    print(f"    包含连接前言和 SETTINGS")

    print("\n  服务端接收数据...")
    server_events = server.receive_data(client_data)
    print(f"  服务端事件:")
    for evt in server_events:
        print(f"    - {evt['type']}")

    server_data = server.get_data_to_send()
    print(f"\n  服务端响应: {len(server_data)} 字节")
    print(f"    包含 SETTINGS ACK 和服务端 SETTINGS")

    print("\n  客户端接收响应...")
    client_events = client.receive_data(server_data)
    print(f"  客户端事件:")
    for evt in client_events:
        print(f"    - {evt['type']}")

    client_ack_data = client.get_data_to_send()
    print(f"\n  客户端发送 SETTINGS ACK: {len(client_ack_data)} 字节")

    print("\n  连接建立完成！")
    print(f"  客户端状态: {client.state}")
    print(f"  服务端状态: {server.state}")

    print("\n--- 发送请求 (多路复用) ---")
    print("  客户端在同一个连接上发起 3 个并发请求:")

    headers1 = [(":method", "GET"), (":path", "/page1"), (":scheme", "https")]
    headers2 = [(":method", "GET"), (":path", "/api/data"), (":scheme", "https")]
    headers3 = [(":method", "POST"), (":path", "/submit"), (":scheme", "https")]

    stream1 = client.create_stream(1)
    stream3 = client.create_stream(3)
    stream5 = client.create_stream(5)

    client.send_headers(1, headers1, end_stream=True)
    client.send_headers(3, headers2, end_stream=True)
    client.send_headers(5, headers3, end_stream=True)

    request_data = client.get_data_to_send()
    print(f"  发送数据总量: {len(request_data)} 字节")
    print(f"  流 1 状态: {stream1.state.name}")
    print(f"  流 3 状态: {stream3.state.name}")
    print(f"  流 5 状态: {stream5.state.name}")

    print("\n  服务端接收请求:")
    server.receive_data(request_data)
    server_events = server.events()
    for evt in server_events:
        if evt['type'] == 'headers_received':
            print(f"    流 {evt['stream_id']}: {evt['headers'][0][1]} {evt['headers'][1][1]}")

    print("\n--- GOAWAY 优雅关闭 ---")
    print("  服务端发送 GOAWAY，告知最后处理的流 ID:")
    server.send_goaway(last_stream_id=5)
    goaway_data = server.get_data_to_send()
    print(f"  GOAWAY 帧大小: {len(goaway_data)} 字节")

    client.receive_data(goaway_data)
    client_events = client.events()
    for evt in client_events:
        if evt['type'] == 'goaway_received':
            print(f"  客户端收到 GOAWAY:")
            print(f"    最后流 ID: {evt['last_stream_id']}")
            print(f"    错误码: {evt['error_code'].name}")


def demo_full_request_response():
    section("八、完整请求-响应演示")

    print("\n模拟一个完整的 HTTP/2 请求响应过程:")
    print("  客户端发送 GET 请求")
    print("  服务端响应 HEADERS + DATA")

    client = HTTP2Connection(is_client=True)
    server = HTTP2Connection(is_client=False)

    print("\n[阶段 1] 连接建立")
    client.initiate_connection()
    data = client.get_data_to_send()
    server.receive_data(data)
    data = server.get_data_to_send()
    client.receive_data(data)
    data = client.get_data_to_send()
    server.receive_data(data)
    print("  连接建立完成")

    print("\n[阶段 2] 客户端发送请求")
    request_headers = [
        (":method", "GET"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/index.html"),
        ("accept", "text/html"),
        ("user-agent", "HTTP2-Demo/1.0"),
    ]
    client.send_headers(1, request_headers, end_stream=True)
    request_data = client.get_data_to_send()

    print(f"  请求头部 ({len(request_headers)} 个):")
    for n, v in request_headers:
        print(f"    {n}: {v}")
    print(f"  帧数据大小: {len(request_data)} 字节")

    print("\n[阶段 3] 服务端处理并响应")
    server.receive_data(request_data)

    response_headers = [
        (":status", "200"),
        ("content-type", "text/html; charset=utf-8"),
        ("content-length", "51"),
        ("server", "DemoServer/1.0"),
    ]
    response_body = b"<html><body>Hello, HTTP/2 World!</body></html>"

    server.send_headers(1, response_headers)
    server.send_data(1, response_body, end_stream=True)
    response_data = server.get_data_to_send()

    print(f"  响应头部 ({len(response_headers)} 个):")
    for n, v in response_headers:
        print(f"    {n}: {v}")
    print(f"  响应体: {response_body.decode()}")
    print(f"  响应数据总大小: {len(response_data)} 字节")

    print("\n[阶段 4] 客户端接收响应")
    events = client.receive_data(response_data)
    print(f"  客户端收到 {len(events)} 个事件:")
    for evt in events:
        if evt['type'] == 'headers_received':
            print(f"    HEADERS - 流 {evt['stream_id']}")
        elif evt['type'] == 'data_received':
            print(f"    DATA - 流 {evt['stream_id']}, {len(evt['data'])} 字节")

    stream = client.get_stream(1)
    print(f"\n  流 1 最终状态: {stream.state.name}")
    print(f"  接收数据: {bytes(stream.recv_data).decode()}")

    print("\n[阶段 5] 统计")
    total_headers_raw = sum(len(n.encode()) + len(v.encode()) + 2 for n, v in request_headers)
    total_headers_raw += sum(len(n.encode()) + len(v.encode()) + 2 for n, v in response_headers)
    print(f"  头部原始大小: {total_headers_raw} 字节")
    print(f"  压缩效果显著，适合重复头部多的场景")


def summary():
    section("总结: HTTP/2 核心改进")

    print("""
1. 二进制帧层
   - 所有通信都是二进制帧
   - 帧类型: DATA, HEADERS, PRIORITY, RST_STREAM, SETTINGS, PUSH_PROMISE, PING, GOAWAY, WINDOW_UPDATE, CONTINUATION
   - 每个帧 9 字节头部 + 可变负载

2. 多路复用
   - 单 TCP 连接上并发多个流
   - 帧交错发送，避免 HTTP/1.1 队头阻塞
   - 队头阻塞被限制在流级别

3. 流状态机
   - IDLE -> OPEN -> HALF_CLOSED -> CLOSED
   - 每个流独立生命周期
   - RST_STREAM 可立即终止

4. HPACK 头部压缩
   - 静态表: 61 个预定义常见头部
   - 动态表: 连接过程中积累
   - 霍夫曼编码: 字符串压缩

5. 流量控制
   - 连接级和流级两级窗口
   - 滑动窗口机制
   - 接收方通过 WINDOW_UPDATE 控制

6. 优先级与依赖
   - 权重决定资源分配比例
   - 依赖树决定发送顺序
   - 独占标志可重排依赖

7. 连接管理
   - SETTINGS 帧协商参数
   - GOAWAY 优雅关闭
   - PING 保活和 RTT 测量
    """)


def main():
    print("\n" + "╔" + "═" * 58 + "╗")
    print("║           HTTP/2 协议栈实现演示                   ║")
    print("╚" + "═" * 58 + "╝")

    demos = [
        ("帧编解码", demo_frame_codec),
        ("HPACK 头部压缩", demo_hpack),
        ("流状态机", demo_stream_state_machine),
        ("多路复用", demo_multiplexing),
        ("流量控制", demo_flow_control),
        ("优先级与依赖树", demo_priority),
        ("连接管理", demo_connection_management),
        ("完整请求响应", demo_full_request_response),
    ]

    print("\n可用演示:")
    for i, (name, _) in enumerate(demos, 1):
        print(f"  {i}. {name}")
    print("  9. 全部演示")
    print("  0. 退出")

    try:
        choice = input("\n请选择 (0-9): ").strip()
    except EOFError:
        choice = "9"

    if choice == "0":
        print("再见!")
        return

    if choice == "9":
        for _, func in demos:
            func()
        summary()
    elif choice.isdigit() and 1 <= int(choice) <= 8:
        demos[int(choice) - 1][1]()
    else:
        print("运行全部演示...")
        for _, func in demos:
            func()
        summary()

    print("\n" + "=" * 60)
    print("  演示完成")
    print("=" * 60)


if __name__ == "__main__":
    main()
