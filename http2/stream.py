from enum import Enum
from typing import Dict, List, Optional, Callable
from dataclasses import dataclass, field

from .constants import StreamState, ErrorCode, FrameType, FrameFlag
from .frames import Frame, HeadersFrame, DataFrame, RstStreamFrame


class StreamStateMachine:
    def __init__(self, stream_id: int, is_local: bool = False):
        self.stream_id = stream_id
        self._state = StreamState.IDLE
        self._is_local = is_local

    @property
    def state(self) -> StreamState:
        return self._state

    def can_send_headers(self) -> bool:
        return self._state in (StreamState.IDLE, StreamState.OPEN, StreamState.HALF_CLOSED_REMOTE)

    def can_send_data(self) -> bool:
        return self._state in (StreamState.OPEN, StreamState.HALF_CLOSED_REMOTE)

    def can_receive_headers(self) -> bool:
        return self._state in (StreamState.IDLE, StreamState.OPEN, StreamState.HALF_CLOSED_LOCAL)

    def can_receive_data(self) -> bool:
        return self._state in (StreamState.OPEN, StreamState.HALF_CLOSED_LOCAL)

    def send_headers(self, end_stream: bool = False):
        if self._state == StreamState.IDLE:
            self._state = StreamState.OPEN
        elif self._state == StreamState.HALF_CLOSED_REMOTE:
            pass
        elif self._state != StreamState.OPEN:
            raise ProtocolError(f"Cannot send HEADERS in state {self._state}")

        if end_stream:
            if self._state == StreamState.OPEN:
                self._state = StreamState.HALF_CLOSED_LOCAL
            elif self._state == StreamState.HALF_CLOSED_REMOTE:
                self._state = StreamState.CLOSED

    def receive_headers(self, end_stream: bool = False):
        if self._state == StreamState.IDLE:
            self._state = StreamState.OPEN
        elif self._state == StreamState.HALF_CLOSED_LOCAL:
            pass
        elif self._state != StreamState.OPEN:
            raise ProtocolError(f"Cannot receive HEADERS in state {self._state}")

        if end_stream:
            if self._state == StreamState.OPEN:
                self._state = StreamState.HALF_CLOSED_REMOTE
            elif self._state == StreamState.HALF_CLOSED_LOCAL:
                self._state = StreamState.CLOSED

    def send_data(self, end_stream: bool = False):
        if self._state not in (StreamState.OPEN, StreamState.HALF_CLOSED_REMOTE):
            raise ProtocolError(f"Cannot send DATA in state {self._state}")

        if end_stream:
            if self._state == StreamState.OPEN:
                self._state = StreamState.HALF_CLOSED_LOCAL
            elif self._state == StreamState.HALF_CLOSED_REMOTE:
                self._state = StreamState.CLOSED

    def receive_data(self, end_stream: bool = False):
        if self._state not in (StreamState.OPEN, StreamState.HALF_CLOSED_LOCAL):
            raise ProtocolError(f"Cannot receive DATA in state {self._state}")

        if end_stream:
            if self._state == StreamState.OPEN:
                self._state = StreamState.HALF_CLOSED_REMOTE
            elif self._state == StreamState.HALF_CLOSED_LOCAL:
                self._state = StreamState.CLOSED

    def send_rst_stream(self):
        if self._state != StreamState.CLOSED:
            self._state = StreamState.CLOSED

    def receive_rst_stream(self):
        if self._state != StreamState.CLOSED:
            self._state = StreamState.CLOSED

    def push_promise_sent(self):
        if self._state == StreamState.IDLE:
            self._state = StreamState.RESERVED_LOCAL

    def push_promise_received(self):
        if self._state == StreamState.IDLE:
            self._state = StreamState.RESERVED_REMOTE

    def send_push_headers(self, end_stream: bool = False):
        if self._state != StreamState.RESERVED_LOCAL:
            raise ProtocolError(f"Cannot send push headers in state {self._state}")
        self._state = StreamState.HALF_CLOSED_REMOTE
        if end_stream:
            self._state = StreamState.CLOSED

    def receive_push_headers(self, end_stream: bool = False):
        if self._state != StreamState.RESERVED_REMOTE:
            raise ProtocolError(f"Cannot receive push headers in state {self._state}")
        self._state = StreamState.HALF_CLOSED_LOCAL
        if end_stream:
            self._state = StreamState.CLOSED

    def close(self):
        self._state = StreamState.CLOSED

    def is_closed(self) -> bool:
        return self._state == StreamState.CLOSED

    def is_open(self) -> bool:
        return self._state in (StreamState.OPEN, StreamState.HALF_CLOSED_LOCAL, StreamState.HALF_CLOSED_REMOTE)


class ProtocolError(Exception):
    def __init__(self, message: str, error_code: ErrorCode = ErrorCode.PROTOCOL_ERROR):
        super().__init__(message)
        self.error_code = error_code


@dataclass
class Stream:
    stream_id: int
    state_machine: StreamStateMachine
    weight: int = 16
    dependency: int = 0
    exclusive: bool = False

    recv_window: int = 65535
    send_window: int = 65535

    recv_data: bytearray = field(default_factory=bytearray)
    recv_headers: List[tuple] = field(default_factory=list)

    send_data_buffer: bytearray = field(default_factory=bytearray)
    send_headers_buffer: List[tuple] = field(default_factory=list)

    error_code: Optional[ErrorCode] = None
    end_stream_sent: bool = False
    end_stream_received: bool = False

    @property
    def state(self) -> StreamState:
        return self.state_machine.state

    @property
    def is_closed(self) -> bool:
        return self.state_machine.is_closed()


class StreamManager:
    def __init__(self, is_client: bool = True):
        self._streams: Dict[int, Stream] = {}
        self._is_client = is_client
        self._next_stream_id = 1 if is_client else 2
        self._max_stream_id = 0
        self._highest_opened_stream = 0

    @property
    def streams(self) -> Dict[int, Stream]:
        return self._streams

    def get_stream(self, stream_id: int) -> Optional[Stream]:
        return self._streams.get(stream_id)

    def create_stream(self, stream_id: Optional[int] = None) -> Stream:
        if stream_id is None:
            stream_id = self._next_stream_id
            self._next_stream_id += 2

        if stream_id in self._streams:
            raise ValueError(f"Stream {stream_id} already exists")

        if stream_id > self._highest_opened_stream:
            self._highest_opened_stream = stream_id

        state_machine = StreamStateMachine(stream_id)
        stream = Stream(stream_id=stream_id, state_machine=state_machine)
        self._streams[stream_id] = stream
        return stream

    def get_or_create_stream(self, stream_id: int) -> Stream:
        stream = self._streams.get(stream_id)
        if stream is None:
            state_machine = StreamStateMachine(stream_id)
            stream = Stream(stream_id=stream_id, state_machine=state_machine)
            self._streams[stream_id] = stream
        return stream

    def remove_stream(self, stream_id: int):
        if stream_id in self._streams:
            del self._streams[stream_id]

    def close_all_streams(self, error_code: ErrorCode = ErrorCode.NO_ERROR):
        for stream in self._streams.values():
            stream.state_machine.close()
            stream.error_code = error_code

    def get_open_streams(self) -> List[Stream]:
        return [s for s in self._streams.values() if not s.is_closed]

    def get_active_stream_count(self) -> int:
        return len(self.get_open_streams())

    def is_id_allowed(self, stream_id: int) -> bool:
        if self._is_client:
            return stream_id % 2 == 1
        else:
            return stream_id % 2 == 0

    def get_next_stream_id(self) -> int:
        next_id = self._next_stream_id
        self._next_stream_id += 2
        return next_id

    def peer_initiated(self, stream_id: int) -> bool:
        if self._is_client:
            return stream_id % 2 == 0
        else:
            return stream_id % 2 == 1

    def handle_frame(self, frame: Frame):
        stream = self.get_or_create_stream(frame.stream_id)

        if isinstance(frame, HeadersFrame):
            if self.peer_initiated(frame.stream_id) and stream.state == StreamState.IDLE:
                stream.state_machine.receive_headers(frame.end_stream)
            else:
                stream.state_machine.receive_headers(frame.end_stream)

            if frame.end_stream:
                stream.end_stream_received = True

        elif isinstance(frame, DataFrame):
            stream.state_machine.receive_data(frame.end_stream)
            stream.recv_data.extend(frame.data)
            if frame.end_stream:
                stream.end_stream_received = True

        elif isinstance(frame, RstStreamFrame):
            stream.state_machine.receive_rst_stream()
            stream.error_code = frame.error_code

        return stream
