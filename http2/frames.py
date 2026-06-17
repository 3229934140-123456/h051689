import struct
from typing import Optional, Dict, List, Tuple
from dataclasses import dataclass, field

from .constants import FrameType, FrameFlag, ErrorCode, SettingType, MAX_FRAME_SIZE


@dataclass
class Frame:
    stream_id: int
    flags: FrameFlag = FrameFlag.NONE

    @property
    def type(self) -> FrameType:
        raise NotImplementedError

    def payload_bytes(self) -> bytes:
        raise NotImplementedError

    def to_bytes(self) -> bytes:
        payload = self.payload_bytes()
        length = len(payload)
        header = struct.pack('!I', length)  # 3 bytes length + 1 byte type
        header = header[1:] + struct.pack('!B', self.type.value)
        header += struct.pack('!B', self.flags.value)
        header += struct.pack('!I', self.stream_id & 0x7FFFFFFF)
        return header + payload


@dataclass
class DataFrame(Frame):
    data: bytes = b''
    padding: bytes = b''

    @property
    def type(self) -> FrameType:
        return FrameType.DATA

    @property
    def padded(self) -> bool:
        return bool(self.flags & FrameFlag.PADDED)

    @property
    def end_stream(self) -> bool:
        return bool(self.flags & FrameFlag.END_STREAM)

    def payload_bytes(self) -> bytes:
        payload = b''
        if self.padded:
            pad_length = len(self.padding)
            payload += struct.pack('!B', pad_length)
        payload += self.data
        if self.padded:
            payload += self.padding
        return payload


@dataclass
class HeadersFrame(Frame):
    data: bytes = b''
    padding: bytes = b''
    exclusive: bool = False
    stream_dependency: int = 0
    weight: int = 16

    @property
    def type(self) -> FrameType:
        return FrameType.HEADERS

    @property
    def end_headers(self) -> bool:
        return bool(self.flags & FrameFlag.END_HEADERS)

    @property
    def padded(self) -> bool:
        return bool(self.flags & FrameFlag.PADDED)

    @property
    def priority(self) -> bool:
        return bool(self.flags & FrameFlag.PRIORITY)

    @property
    def end_stream(self) -> bool:
        return bool(self.flags & FrameFlag.END_STREAM)

    def payload_bytes(self) -> bytes:
        payload = b''
        if self.padded:
            payload += struct.pack('!B', len(self.padding))
        if self.priority:
            dep = self.stream_dependency & 0x7FFFFFFF
            if self.exclusive:
                dep |= 0x80000000
            payload += struct.pack('!I', dep)
            payload += struct.pack('!B', self.weight - 1)
        payload += self.data
        if self.padded:
            payload += self.padding
        return payload


@dataclass
class PriorityFrame(Frame):
    exclusive: bool = False
    stream_dependency: int = 0
    weight: int = 16

    @property
    def type(self) -> FrameType:
        return FrameType.PRIORITY

    def payload_bytes(self) -> bytes:
        dep = self.stream_dependency & 0x7FFFFFFF
        if self.exclusive:
            dep |= 0x80000000
        payload = struct.pack('!I', dep)
        payload += struct.pack('!B', self.weight - 1)
        return payload


@dataclass
class RstStreamFrame(Frame):
    error_code: ErrorCode = ErrorCode.NO_ERROR

    @property
    def type(self) -> FrameType:
        return FrameType.RST_STREAM

    def payload_bytes(self) -> bytes:
        return struct.pack('!I', self.error_code.value)


@dataclass
class SettingsFrame(Frame):
    settings: Dict[SettingType, int] = field(default_factory=dict)

    @property
    def type(self) -> FrameType:
        return FrameType.SETTINGS

    @property
    def ack(self) -> bool:
        return bool(self.flags & FrameFlag.ACK)

    def payload_bytes(self) -> bytes:
        payload = b''
        for key, value in self.settings.items():
            payload += struct.pack('!HI', key.value, value)
        return payload


@dataclass
class PushPromiseFrame(Frame):
    promised_stream_id: int = 0
    data: bytes = b''
    padding: bytes = b''

    @property
    def type(self) -> FrameType:
        return FrameType.PUSH_PROMISE

    @property
    def end_headers(self) -> bool:
        return bool(self.flags & FrameFlag.END_HEADERS)

    @property
    def padded(self) -> bool:
        return bool(self.flags & FrameFlag.PADDED)

    def payload_bytes(self) -> bytes:
        payload = b''
        if self.padded:
            payload += struct.pack('!B', len(self.padding))
        payload += struct.pack('!I', self.promised_stream_id & 0x7FFFFFFF)
        payload += self.data
        if self.padded:
            payload += self.padding
        return payload


@dataclass
class PingFrame(Frame):
    data: bytes = b'\x00' * 8

    @property
    def type(self) -> FrameType:
        return FrameType.PING

    @property
    def ack(self) -> bool:
        return bool(self.flags & FrameFlag.ACK)

    def payload_bytes(self) -> bytes:
        return self.data[:8].ljust(8, b'\x00')


@dataclass
class GoawayFrame(Frame):
    last_stream_id: int = 0
    error_code: ErrorCode = ErrorCode.NO_ERROR
    debug_data: bytes = b''

    @property
    def type(self) -> FrameType:
        return FrameType.GOAWAY

    def payload_bytes(self) -> bytes:
        payload = struct.pack('!I', self.last_stream_id & 0x7FFFFFFF)
        payload += struct.pack('!I', self.error_code.value)
        payload += self.debug_data
        return payload


@dataclass
class WindowUpdateFrame(Frame):
    window_size_increment: int = 0

    @property
    def type(self) -> FrameType:
        return FrameType.WINDOW_UPDATE

    def payload_bytes(self) -> bytes:
        return struct.pack('!I', self.window_size_increment & 0x7FFFFFFF)


@dataclass
class ContinuationFrame(Frame):
    data: bytes = b''

    @property
    def type(self) -> FrameType:
        return FrameType.CONTINUATION

    @property
    def end_headers(self) -> bool:
        return bool(self.flags & FrameFlag.END_HEADERS)

    def payload_bytes(self) -> bytes:
        return self.data


class FrameDecoder:
    def __init__(self):
        self._buffer = b''
        self._header_size = 9

    def feed(self, data: bytes) -> List[Frame]:
        self._buffer += data
        frames = []
        while len(self._buffer) >= self._header_size:
            length = struct.unpack('!I', b'\x00' + self._buffer[:3])[0]
            if len(self._buffer) < self._header_size + length:
                break
            frame = self._decode_frame(self._buffer[:self._header_size + length])
            frames.append(frame)
            self._buffer = self._buffer[self._header_size + length:]
        return frames

    def _decode_frame(self, data: bytes) -> Frame:
        length = struct.unpack('!I', b'\x00' + data[:3])[0]
        frame_type = FrameType(data[3])
        flags = FrameFlag(data[4])
        stream_id = struct.unpack('!I', data[5:9])[0] & 0x7FFFFFFF
        payload = data[9:9 + length]

        if frame_type == FrameType.DATA:
            return self._decode_data_frame(stream_id, flags, payload)
        elif frame_type == FrameType.HEADERS:
            return self._decode_headers_frame(stream_id, flags, payload)
        elif frame_type == FrameType.PRIORITY:
            return self._decode_priority_frame(stream_id, flags, payload)
        elif frame_type == FrameType.RST_STREAM:
            return self._decode_rst_stream_frame(stream_id, flags, payload)
        elif frame_type == FrameType.SETTINGS:
            return self._decode_settings_frame(stream_id, flags, payload)
        elif frame_type == FrameType.PUSH_PROMISE:
            return self._decode_push_promise_frame(stream_id, flags, payload)
        elif frame_type == FrameType.PING:
            return self._decode_ping_frame(stream_id, flags, payload)
        elif frame_type == FrameType.GOAWAY:
            return self._decode_goaway_frame(stream_id, flags, payload)
        elif frame_type == FrameType.WINDOW_UPDATE:
            return self._decode_window_update_frame(stream_id, flags, payload)
        elif frame_type == FrameType.CONTINUATION:
            return self._decode_continuation_frame(stream_id, flags, payload)
        else:
            return Frame(stream_id=stream_id, flags=flags)

    def _decode_data_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> DataFrame:
        padding = b''
        data = payload
        if flags & FrameFlag.PADDED:
            pad_len = payload[0]
            data = payload[1:len(payload) - pad_len]
            padding = payload[len(payload) - pad_len:]
        return DataFrame(stream_id=stream_id, flags=flags, data=data, padding=padding)

    def _decode_headers_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> HeadersFrame:
        offset = 0
        padding = b''
        exclusive = False
        stream_dependency = 0
        weight = 16
        data = payload

        if flags & FrameFlag.PADDED:
            pad_len = payload[0]
            offset = 1
            padding = payload[len(payload) - pad_len:]
            data = payload[offset:len(payload) - pad_len]
        else:
            data = payload

        if flags & FrameFlag.PRIORITY:
            dep_data = data[:4]
            dep = struct.unpack('!I', dep_data)[0]
            exclusive = bool(dep & 0x80000000)
            stream_dependency = dep & 0x7FFFFFFF
            weight = data[4] + 1
            data = data[5:]

        return HeadersFrame(
            stream_id=stream_id,
            flags=flags,
            data=data,
            padding=padding,
            exclusive=exclusive,
            stream_dependency=stream_dependency,
            weight=weight,
        )

    def _decode_priority_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> PriorityFrame:
        dep = struct.unpack('!I', payload[:4])[0]
        exclusive = bool(dep & 0x80000000)
        stream_dependency = dep & 0x7FFFFFFF
        weight = payload[4] + 1
        return PriorityFrame(
            stream_id=stream_id,
            flags=flags,
            exclusive=exclusive,
            stream_dependency=stream_dependency,
            weight=weight,
        )

    def _decode_rst_stream_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> RstStreamFrame:
        error_code = ErrorCode(struct.unpack('!I', payload[:4])[0])
        return RstStreamFrame(stream_id=stream_id, flags=flags, error_code=error_code)

    def _decode_settings_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> SettingsFrame:
        settings: Dict[SettingType, int] = {}
        for i in range(0, len(payload), 6):
            key = SettingType(struct.unpack('!H', payload[i:i + 2])[0])
            value = struct.unpack('!I', payload[i + 2:i + 6])[0]
            settings[key] = value
        return SettingsFrame(stream_id=stream_id, flags=flags, settings=settings)

    def _decode_push_promise_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> PushPromiseFrame:
        offset = 0
        padding = b''
        if flags & FrameFlag.PADDED:
            pad_len = payload[0]
            offset = 1
            padding = payload[len(payload) - pad_len:]
        promised_stream_id = struct.unpack('!I', payload[offset:offset + 4])[0] & 0x7FFFFFFF
        data = payload[offset + 4:len(payload) - len(padding)]
        return PushPromiseFrame(
            stream_id=stream_id,
            flags=flags,
            promised_stream_id=promised_stream_id,
            data=data,
            padding=padding,
        )

    def _decode_ping_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> PingFrame:
        return PingFrame(stream_id=stream_id, flags=flags, data=payload[:8])

    def _decode_goaway_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> GoawayFrame:
        last_stream_id = struct.unpack('!I', payload[:4])[0] & 0x7FFFFFFF
        error_code = ErrorCode(struct.unpack('!I', payload[4:8])[0])
        debug_data = payload[8:]
        return GoawayFrame(
            stream_id=stream_id,
            flags=flags,
            last_stream_id=last_stream_id,
            error_code=error_code,
            debug_data=debug_data,
        )

    def _decode_window_update_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> WindowUpdateFrame:
        increment = struct.unpack('!I', payload[:4])[0] & 0x7FFFFFFF
        return WindowUpdateFrame(
            stream_id=stream_id,
            flags=flags,
            window_size_increment=increment,
        )

    def _decode_continuation_frame(self, stream_id: int, flags: FrameFlag, payload: bytes) -> ContinuationFrame:
        return ContinuationFrame(stream_id=stream_id, flags=flags, data=payload)


class FrameEncoder:
    @staticmethod
    def encode(frame: Frame) -> bytes:
        return frame.to_bytes()
