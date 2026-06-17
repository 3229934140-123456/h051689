from enum import IntEnum, IntFlag

# HTTP/2 连接前言 (client magic)
CLIENT_MAGIC = b'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'

# 帧类型
class FrameType(IntEnum):
    DATA = 0x0
    HEADERS = 0x1
    PRIORITY = 0x2
    RST_STREAM = 0x3
    SETTINGS = 0x4
    PUSH_PROMISE = 0x5
    PING = 0x6
    GOAWAY = 0x7
    WINDOW_UPDATE = 0x8
    CONTINUATION = 0x9

# 帧标志
class FrameFlag(IntFlag):
    NONE = 0x0
    END_STREAM = 0x1
    ACK = 0x1
    END_HEADERS = 0x4
    PADDED = 0x8
    PRIORITY = 0x20

# 错误码
class ErrorCode(IntEnum):
    NO_ERROR = 0x0
    PROTOCOL_ERROR = 0x1
    INTERNAL_ERROR = 0x2
    FLOW_CONTROL_ERROR = 0x3
    SETTINGS_TIMEOUT = 0x4
    STREAM_CLOSED = 0x5
    FRAME_SIZE_ERROR = 0x6
    REFUSED_STREAM = 0x7
    CANCEL = 0x8
    COMPRESSION_ERROR = 0x9
    CONNECT_ERROR = 0xa
    ENHANCE_YOUR_CALM = 0xb
    INADEQUATE_SECURITY = 0xc
    HTTP_1_1_REQUIRED = 0xd

# 流状态
class StreamState(IntEnum):
    IDLE = 0
    RESERVED_LOCAL = 1
    RESERVED_REMOTE = 2
    OPEN = 3
    HALF_CLOSED_LOCAL = 4
    HALF_CLOSED_REMOTE = 5
    CLOSED = 6

# SETTINGS 参数
class SettingType(IntEnum):
    HEADER_TABLE_SIZE = 0x1
    ENABLE_PUSH = 0x2
    MAX_CONCURRENT_STREAMS = 0x3
    INITIAL_WINDOW_SIZE = 0x4
    MAX_FRAME_SIZE = 0x5
    MAX_HEADER_LIST_SIZE = 0x6

# 默认设置值
DEFAULT_SETTINGS = {
    SettingType.HEADER_TABLE_SIZE: 4096,
    SettingType.ENABLE_PUSH: 1,
    SettingType.MAX_CONCURRENT_STREAMS: 2 ** 32 - 1,
    SettingType.INITIAL_WINDOW_SIZE: 65535,
    SettingType.MAX_FRAME_SIZE: 16384,
    SettingType.MAX_HEADER_LIST_SIZE: 2 ** 32 - 1,
}

# 初始窗口大小
DEFAULT_INITIAL_WINDOW_SIZE = 65535

# 最大帧大小
MAX_FRAME_SIZE = 16384
MAX_ALLOWED_FRAME_SIZE = 2 ** 24 - 1

# 流 ID
ROOT_STREAM_ID = 0
MAX_STREAM_ID = 2 ** 31 - 1

# HPACK 相关
STATIC_TABLE_SIZE = 61
