import struct
from typing import List, Dict, Optional, Callable, Tuple
from dataclasses import dataclass, field

from .constants import (
    FrameType, FrameFlag, ErrorCode, StreamState, SettingType,
    DEFAULT_SETTINGS, CLIENT_MAGIC, DEFAULT_INITIAL_WINDOW_SIZE,
    MAX_FRAME_SIZE, STATIC_TABLE_SIZE,
)
from .frames import (
    Frame, DataFrame, HeadersFrame, PriorityFrame, RstStreamFrame,
    SettingsFrame, PushPromiseFrame, PingFrame, GoawayFrame,
    WindowUpdateFrame, ContinuationFrame, FrameDecoder, FrameEncoder,
)
from .hpack import HPackEncoder, HPackDecoder
from .stream import StreamManager, Stream, StreamStateMachine, ProtocolError
from .flow_control import FlowController, ReceiverFlowController, FlowControlError
from .priority import PriorityTree


class ConnectionState:
    IDLE = 'idle'
    CONNECTING = 'connecting'
    CONNECTED = 'connected'
    GOING_AWAY = 'going_away'
    CLOSED = 'closed'


class HTTP2Connection:
    def __init__(self, is_client: bool = True):
        self._is_client = is_client
        self._state = ConnectionState.IDLE

        self._frame_decoder = FrameDecoder()
        self._frame_encoder = FrameEncoder()

        self._hpack_encoder = HPackEncoder()
        self._hpack_decoder = HPackDecoder()

        self._stream_manager = StreamManager(is_client=is_client)
        self._flow_controller = FlowController(DEFAULT_INITIAL_WINDOW_SIZE)
        self._receiver_flow = ReceiverFlowController(DEFAULT_INITIAL_WINDOW_SIZE)
        self._priority_tree = PriorityTree()

        self._local_settings: Dict[SettingType, int] = dict(DEFAULT_SETTINGS)
        self._remote_settings: Dict[SettingType, int] = dict(DEFAULT_SETTINGS)
        self._pending_settings_ack = False

        self._send_buffer: bytearray = bytearray()
        self._last_stream_id = 0
        self._max_stream_id = 0

        self._header_block_buffer: Dict[int, bytes] = {}
        self._continuation_stream_id: Optional[int] = None

        self._events: List[dict] = []

        self._goaway_sent = False
        self._goaway_received = False

    @property
    def state(self) -> str:
        return self._state

    @property
    def is_client(self) -> bool:
        return self._is_client

    @property
    def stream_manager(self) -> StreamManager:
        return self._stream_manager

    @property
    def priority_tree(self) -> PriorityTree:
        return self._priority_tree

    @property
    def local_settings(self) -> Dict[SettingType, int]:
        return dict(self._local_settings)

    @property
    def remote_settings(self) -> Dict[SettingType, int]:
        return dict(self._remote_settings)

    def events(self) -> List[dict]:
        events = list(self._events)
        self._events.clear()
        return events

    def initiate_connection(self):
        if self._state != ConnectionState.IDLE:
            raise ConnectionError("Connection already initiated")

        self._state = ConnectionState.CONNECTING

        if self._is_client:
            self._send_buffer.extend(CLIENT_MAGIC)
            settings_frame = SettingsFrame(
                stream_id=0,
                flags=FrameFlag.NONE,
                settings=self._local_settings,
            )
            self._buffer_frame(settings_frame)
        else:
            pass

    def initiate_with_preface(self):
        self._send_buffer.extend(CLIENT_MAGIC)
        self._state = ConnectionState.CONNECTING

    def send_settings(self, settings: Optional[Dict[SettingType, int]] = None):
        if settings:
            self._local_settings.update(settings)

        frame = SettingsFrame(
            stream_id=0,
            flags=FrameFlag.NONE,
            settings=self._local_settings,
        )
        self._buffer_frame(frame)
        self._pending_settings_ack = True

    def send_ping(self, data: bytes = b'\x00' * 8, ack: bool = False):
        frame = PingFrame(
            stream_id=0,
            flags=FrameFlag.ACK if ack else FrameFlag.NONE,
            data=data,
        )
        self._buffer_frame(frame)

    def send_headers(self, stream_id: int, headers: List[Tuple[str, str]],
                     end_stream: bool = False,
                     stream_dependency: int = 0,
                     weight: int = 16,
                     exclusive: bool = False):
        stream = self._stream_manager.get_stream(stream_id)
        if stream is None:
            stream = self._stream_manager.create_stream(stream_id)

        if not stream.state_machine.can_send_headers():
            raise ProtocolError(f"Cannot send headers on stream {stream_id} in state {stream.state}")

        encoded_headers = self._hpack_encoder.encode_headers(headers)

        max_frame_size = self._remote_settings[SettingType.MAX_FRAME_SIZE]

        priority_flag = bool(stream_dependency or weight != 16 or exclusive)

        if priority_flag:
            self._priority_tree.add_stream(
                stream_id, stream_dependency, weight, exclusive
            )
            stream.dependency = stream_dependency
            stream.weight = weight
            stream.exclusive = exclusive

        if len(encoded_headers) <= max_frame_size:
            flags = FrameFlag.END_HEADERS
            if end_stream:
                flags |= FrameFlag.END_STREAM
            if priority_flag:
                flags |= FrameFlag.PRIORITY

            frame = HeadersFrame(
                stream_id=stream_id,
                flags=flags,
                data=encoded_headers,
                exclusive=exclusive,
                stream_dependency=stream_dependency,
                weight=weight,
            )
            self._buffer_frame(frame)
        else:
            flags = FrameFlag.NONE
            if end_stream:
                flags |= FrameFlag.END_STREAM
            if priority_flag:
                flags |= FrameFlag.PRIORITY

            first_chunk = encoded_headers[:max_frame_size]
            frame = HeadersFrame(
                stream_id=stream_id,
                flags=flags,
                data=first_chunk,
                exclusive=exclusive,
                stream_dependency=stream_dependency,
                weight=weight,
            )
            self._buffer_frame(frame)

            remaining = encoded_headers[max_frame_size:]
            while remaining:
                chunk_size = min(max_frame_size, len(remaining))
                chunk = remaining[:chunk_size]
                remaining = remaining[chunk_size:]
                end_headers = len(remaining) == 0

                cont_frame = ContinuationFrame(
                    stream_id=stream_id,
                    flags=FrameFlag.END_HEADERS if end_headers else FrameFlag.NONE,
                    data=chunk,
                )
                self._buffer_frame(cont_frame)

        stream.state_machine.send_headers(end_stream)
        if end_stream:
            stream.end_stream_sent = True

    def send_data(self, stream_id: int, data: bytes, end_stream: bool = False) -> int:
        stream = self._stream_manager.get_stream(stream_id)
        if stream is None:
            raise ValueError(f"Stream {stream_id} does not exist")

        if not stream.state_machine.can_send_data():
            raise ProtocolError(f"Cannot send data on stream {stream_id} in state {stream.state}")

        max_frame_size = self._remote_settings[SettingType.MAX_FRAME_SIZE]
        available = self._flow_controller.available_send(stream_id)

        if available <= 0:
            stream.send_data_buffer.extend(data)
            if end_stream:
                stream.end_stream_sent = False
            return 0

        to_send = min(len(data), available)
        actual_sent = 0

        remaining = data[:to_send]
        first = True

        while remaining:
            chunk_size = min(max_frame_size, len(remaining))
            chunk = remaining[:chunk_size]
            remaining = remaining[chunk_size:]

            is_last = len(remaining) == 0
            is_end = end_stream and is_last

            self._flow_controller.consume_send_window(stream_id, len(chunk))

            frame = DataFrame(
                stream_id=stream_id,
                flags=FrameFlag.END_STREAM if is_end else FrameFlag.NONE,
                data=chunk,
            )
            self._buffer_frame(frame)

            actual_sent += len(chunk)
            first = False

        if to_send < len(data):
            stream.send_data_buffer.extend(data[to_send:])

        stream.state_machine.send_data(end_stream and actual_sent >= len(data))
        if end_stream and actual_sent >= len(data):
            stream.end_stream_sent = True

        return actual_sent

    def send_rst_stream(self, stream_id: int, error_code: ErrorCode = ErrorCode.NO_ERROR):
        stream = self._stream_manager.get_stream(stream_id)
        if stream is None:
            return

        frame = RstStreamFrame(
            stream_id=stream_id,
            flags=FrameFlag.NONE,
            error_code=error_code,
        )
        self._buffer_frame(frame)

        stream.state_machine.send_rst_stream()
        stream.error_code = error_code
        self._flow_controller.remove_stream(stream_id)
        self._receiver_flow.remove_stream(stream_id)
        self._priority_tree.remove_stream(stream_id)

    def send_goaway(self, last_stream_id: int, error_code: ErrorCode = ErrorCode.NO_ERROR,
                    debug_data: bytes = b''):
        if self._goaway_sent:
            return

        frame = GoawayFrame(
            stream_id=0,
            flags=FrameFlag.NONE,
            last_stream_id=last_stream_id,
            error_code=error_code,
            debug_data=debug_data,
        )
        self._buffer_frame(frame)
        self._goaway_sent = True
        self._state = ConnectionState.GOING_AWAY

    def send_window_update(self, stream_id: int, increment: int):
        frame = WindowUpdateFrame(
            stream_id=stream_id,
            flags=FrameFlag.NONE,
            window_size_increment=increment,
        )
        self._buffer_frame(frame)

    def receive_data(self, data: bytes) -> List[dict]:
        frames = self._frame_decoder.feed(data)
        for frame in frames:
            self._handle_frame(frame)
        return self.events()

    def _handle_frame(self, frame: Frame):
        if self._state == ConnectionState.IDLE and self._is_client:
            pass

        if frame.stream_id > 0:
            if frame.stream_id > self._max_stream_id:
                self._max_stream_id = frame.stream_id

        if isinstance(frame, SettingsFrame):
            self._handle_settings(frame)
        elif isinstance(frame, PingFrame):
            self._handle_ping(frame)
        elif isinstance(frame, GoawayFrame):
            self._handle_goaway(frame)
        elif isinstance(frame, WindowUpdateFrame):
            self._handle_window_update(frame)
        elif isinstance(frame, HeadersFrame):
            self._handle_headers(frame)
        elif isinstance(frame, ContinuationFrame):
            self._handle_continuation(frame)
        elif isinstance(frame, DataFrame):
            self._handle_data(frame)
        elif isinstance(frame, RstStreamFrame):
            self._handle_rst_stream(frame)
        elif isinstance(frame, PriorityFrame):
            self._handle_priority(frame)
        elif isinstance(frame, PushPromiseFrame):
            self._handle_push_promise(frame)

    def _handle_settings(self, frame: SettingsFrame):
        if frame.stream_id != 0:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "SETTINGS on non-zero stream")
            return

        if frame.ack:
            self._pending_settings_ack = False
            self._events.append({
                'type': 'settings_ack',
            })
        else:
            settings = frame.settings
            for key, value in settings.items():
                if key == SettingType.INITIAL_WINDOW_SIZE:
                    self._flow_controller.set_initial_window_size(value)
                elif key == SettingType.HEADER_TABLE_SIZE:
                    self._hpack_encoder.set_max_dynamic_table_size(value)
                elif key == SettingType.MAX_FRAME_SIZE:
                    if value < 16384 or value > 2**24 - 1:
                        self._connection_error(ErrorCode.PROTOCOL_ERROR, "Invalid MAX_FRAME_SIZE")
                        return

                self._remote_settings[key] = value

            self._events.append({
                'type': 'settings_received',
                'settings': dict(settings),
            })

            ack_frame = SettingsFrame(
                stream_id=0,
                flags=FrameFlag.ACK,
                settings={},
            )
            self._buffer_frame(ack_frame)

    def _handle_ping(self, frame: PingFrame):
        if frame.stream_id != 0:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "PING on non-zero stream")
            return

        if frame.ack:
            self._events.append({
                'type': 'ping_ack',
                'data': frame.data,
            })
        else:
            self.send_ping(frame.data, ack=True)
            self._events.append({
                'type': 'ping_received',
                'data': frame.data,
            })

    def _handle_goaway(self, frame: GoawayFrame):
        self._goaway_received = True
        self._last_stream_id = frame.last_stream_id
        self._state = ConnectionState.GOING_AWAY

        self._events.append({
            'type': 'goaway_received',
            'last_stream_id': frame.last_stream_id,
            'error_code': frame.error_code,
            'debug_data': frame.debug_data,
        })

    def _handle_window_update(self, frame: WindowUpdateFrame):
        if frame.window_size_increment == 0:
            if frame.stream_id == 0:
                self._connection_error(ErrorCode.PROTOCOL_ERROR, "Zero window increment")
            else:
                self.send_rst_stream(frame.stream_id, ErrorCode.PROTOCOL_ERROR)
            return

        try:
            self._flow_controller.update_on_window_update(
                frame.stream_id, frame.window_size_increment
            )
        except FlowControlError:
            if frame.stream_id == 0:
                self._connection_error(ErrorCode.FLOW_CONTROL_ERROR, "Window overflow")
            else:
                self.send_rst_stream(frame.stream_id, ErrorCode.FLOW_CONTROL_ERROR)

        if frame.stream_id == 0:
            self._events.append({
                'type': 'window_update',
                'stream_id': 0,
                'increment': frame.window_size_increment,
            })
        else:
            self._events.append({
                'type': 'stream_window_update',
                'stream_id': frame.stream_id,
                'increment': frame.window_size_increment,
            })

        self._try_flush_send_buffers()

    def _handle_headers(self, frame: HeadersFrame):
        stream_id = frame.stream_id

        if stream_id == 0:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "HEADERS on stream 0")
            return

        if self._continuation_stream_id is not None:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "HEADERS during CONTINUATION")
            return

        stream = self._stream_manager.handle_frame(frame)

        if frame.priority:
            self._priority_tree.add_stream(
                stream_id, frame.stream_dependency, frame.weight, frame.exclusive
            )
            stream.dependency = frame.stream_dependency
            stream.weight = frame.weight
            stream.exclusive = frame.exclusive

        if frame.end_headers:
            headers = self._hpack_decoder.decode(frame.data)
            stream.recv_headers.extend(headers)

            self._events.append({
                'type': 'headers_received',
                'stream_id': stream_id,
                'headers': list(headers),
                'end_stream': frame.end_stream,
            })
        else:
            self._header_block_buffer[stream_id] = frame.data
            self._continuation_stream_id = stream_id

    def _handle_continuation(self, frame: ContinuationFrame):
        stream_id = frame.stream_id

        if self._continuation_stream_id != stream_id:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "Unexpected CONTINUATION")
            return

        self._header_block_buffer[stream_id] += frame.data

        if frame.end_headers:
            stream = self._stream_manager.get_stream(stream_id)
            if stream:
                headers = self._hpack_decoder.decode(self._header_block_buffer[stream_id])
                stream.recv_headers.extend(headers)

                self._events.append({
                    'type': 'headers_received',
                    'stream_id': stream_id,
                    'headers': list(headers),
                    'end_stream': False,
                })

            del self._header_block_buffer[stream_id]
            self._continuation_stream_id = None

    def _handle_data(self, frame: DataFrame):
        stream_id = frame.stream_id

        if stream_id == 0:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "DATA on stream 0")
            return

        stream = self._stream_manager.get_stream(stream_id)
        if stream is None:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "DATA on unknown stream")
            return

        if stream.is_closed:
            self.send_rst_stream(stream_id, ErrorCode.STREAM_CLOSED)
            return

        data_length = len(frame.data)

        if self._receiver_flow.connection_window_remaining < data_length:
            self._connection_error(ErrorCode.FLOW_CONTROL_ERROR, "Connection flow control")
            return

        stream = self._stream_manager.handle_frame(frame)

        updates = self._receiver_flow.data_received(stream_id, data_length)

        for target_id, increment in updates.items():
            self.send_window_update(target_id, increment)

        if frame.end_stream:
            stream.end_stream_received = True

        self._events.append({
            'type': 'data_received',
            'stream_id': stream_id,
            'data': frame.data,
            'end_stream': frame.end_stream,
        })

    def _handle_rst_stream(self, frame: RstStreamFrame):
        stream = self._stream_manager.get_stream(frame.stream_id)
        if stream:
            self._stream_manager.handle_frame(frame)
            self._flow_controller.remove_stream(frame.stream_id)
            self._receiver_flow.remove_stream(frame.stream_id)
            self._priority_tree.remove_stream(frame.stream_id)

        self._events.append({
            'type': 'rst_stream_received',
            'stream_id': frame.stream_id,
            'error_code': frame.error_code,
        })

    def _handle_priority(self, frame: PriorityFrame):
        if frame.stream_id == 0:
            self._connection_error(ErrorCode.PROTOCOL_ERROR, "PRIORITY on stream 0")
            return

        self._priority_tree.add_stream(
            frame.stream_id, frame.stream_dependency, frame.weight, frame.exclusive
        )

        stream = self._stream_manager.get_stream(frame.stream_id)
        if stream:
            stream.dependency = frame.stream_dependency
            stream.weight = frame.weight
            stream.exclusive = frame.exclusive

    def _handle_push_promise(self, frame: PushPromiseFrame):
        self._events.append({
            'type': 'push_promise_received',
            'stream_id': frame.stream_id,
            'promised_stream_id': frame.promised_stream_id,
        })

    def _connection_error(self, error_code: ErrorCode, message: str):
        self._events.append({
            'type': 'connection_error',
            'error_code': error_code,
            'message': message,
        })
        self.send_goaway(0, error_code, message.encode())
        self._state = ConnectionState.CLOSED

    def _try_flush_send_buffers(self):
        active_streams = self._stream_manager.get_open_streams()
        stream_ids = [s.stream_id for s in active_streams if s.send_data_buffer]

        if not stream_ids:
            return

        ordered = self._priority_tree.compute_send_order(stream_ids)

        for stream_id in ordered:
            stream = self._stream_manager.get_stream(stream_id)
            if stream and stream.send_data_buffer:
                data = bytes(stream.send_data_buffer)
                stream.send_data_buffer.clear()
                self.send_data(stream_id, data, stream.end_stream_sent)

    def get_data_to_send(self) -> bytes:
        data = bytes(self._send_buffer)
        self._send_buffer.clear()
        return data

    def _buffer_frame(self, frame: Frame):
        self._send_buffer.extend(self._frame_encoder.encode(frame))

    def get_stream(self, stream_id: int) -> Optional[Stream]:
        return self._stream_manager.get_stream(stream_id)

    def create_stream(self, stream_id: Optional[int] = None) -> Stream:
        stream = self._stream_manager.create_stream(stream_id)
        self._flow_controller.init_stream(stream.stream_id)
        self._receiver_flow.init_stream(stream.stream_id)
        return stream

    def next_stream_id(self) -> int:
        return self._stream_manager.get_next_stream_id()

    def close(self):
        if self._state != ConnectionState.CLOSED:
            if not self._goaway_sent:
                self.send_goaway(self._max_stream_id, ErrorCode.NO_ERROR)
            self._state = ConnectionState.CLOSED
            self._stream_manager.close_all_streams()
