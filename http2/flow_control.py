from typing import Dict, Optional
from dataclasses import dataclass

from .constants import DEFAULT_INITIAL_WINDOW_SIZE, ErrorCode
from .stream import Stream, StreamManager


class FlowControlError(Exception):
    def __init__(self, message: str, error_code: ErrorCode = ErrorCode.FLOW_CONTROL_ERROR):
        super().__init__(message)
        self.error_code = error_code


class FlowController:
    def __init__(self, initial_window_size: int = DEFAULT_INITIAL_WINDOW_SIZE):
        self._connection_window: int = initial_window_size
        self._initial_window_size: int = initial_window_size
        self._stream_windows: Dict[int, int] = {}
        self._max_window_size: int = 2 ** 31 - 1

    @property
    def connection_window(self) -> int:
        return self._connection_window

    @property
    def initial_window_size(self) -> int:
        return self._initial_window_size

    def set_initial_window_size(self, new_size: int):
        if new_size > self._max_window_size:
            raise FlowControlError("Initial window size too large")

        delta = new_size - self._initial_window_size
        self._initial_window_size = new_size

        for stream_id in list(self._stream_windows.keys()):
            self._stream_windows[stream_id] += delta
            if self._stream_windows[stream_id] > self._max_window_size:
                raise FlowControlError(f"Stream {stream_id} window overflow")

    def init_stream(self, stream_id: int):
        self._stream_windows[stream_id] = self._initial_window_size

    def remove_stream(self, stream_id: int):
        if stream_id in self._stream_windows:
            del self._stream_windows[stream_id]

    def get_stream_window(self, stream_id: int) -> int:
        return self._stream_windows.get(stream_id, self._initial_window_size)

    def update_connection_window(self, increment: int):
        new_window = self._connection_window + increment
        if new_window > self._max_window_size:
            raise FlowControlError("Connection window overflow")
        self._connection_window = new_window

    def update_stream_window(self, stream_id: int, increment: int):
        if stream_id not in self._stream_windows:
            self.init_stream(stream_id)

        new_window = self._stream_windows[stream_id] + increment
        if new_window > self._max_window_size:
            raise FlowControlError(f"Stream {stream_id} window overflow")
        self._stream_windows[stream_id] = new_window

    def can_send(self, stream_id: int, size: int) -> bool:
        stream_window = self._stream_windows.get(stream_id, self._initial_window_size)
        return size <= stream_window and size <= self._connection_window

    def consume_send_window(self, stream_id: int, size: int) -> int:
        stream_window = self._stream_windows.get(stream_id, self._initial_window_size)
        actual = min(size, stream_window, self._connection_window)

        if actual < 0:
            actual = 0

        self._connection_window -= actual
        self._stream_windows[stream_id] = stream_window - actual

        return actual

    def data_received(self, stream_id: int, size: int):
        self._stream_windows[stream_id] = self._stream_windows.get(stream_id, self._initial_window_size) - size

    def available_send(self, stream_id: int) -> int:
        stream_window = self._stream_windows.get(stream_id, self._initial_window_size)
        return min(stream_window, self._connection_window)

    def update_on_window_update(self, frame_stream_id: int, increment: int):
        if increment <= 0:
            raise FlowControlError("Window update increment must be positive")

        if frame_stream_id == 0:
            self.update_connection_window(increment)
        else:
            self.update_stream_window(frame_stream_id, increment)


class ReceiverFlowController:
    def __init__(self, initial_window_size: int = DEFAULT_INITIAL_WINDOW_SIZE):
        self._connection_window_remaining: int = initial_window_size
        self._initial_window_size: int = initial_window_size
        self._stream_windows: Dict[int, int] = {}
        self._window_update_threshold: int = initial_window_size // 2

    @property
    def connection_window_remaining(self) -> int:
        return self._connection_window_remaining

    def set_initial_window_size(self, new_size: int):
        self._initial_window_size = new_size

    def init_stream(self, stream_id: int):
        self._stream_windows[stream_id] = self._initial_window_size

    def remove_stream(self, stream_id: int):
        if stream_id in self._stream_windows:
            del self._stream_windows[stream_id]

    def get_stream_window(self, stream_id: int) -> int:
        return self._stream_windows.get(stream_id, self._initial_window_size)

    def data_received(self, stream_id: int, size: int) -> Dict[int, int]:
        updates = {}

        self._connection_window_remaining -= size
        if self._connection_window_remaining < self._window_update_threshold:
            increment = self._initial_window_size - self._connection_window_remaining
            self._connection_window_remaining = self._initial_window_size
            updates[0] = increment

        if stream_id not in self._stream_windows:
            self.init_stream(stream_id)

        self._stream_windows[stream_id] -= size
        if self._stream_windows[stream_id] < self._window_update_threshold:
            increment = self._initial_window_size - self._stream_windows[stream_id]
            self._stream_windows[stream_id] = self._initial_window_size
            updates[stream_id] = increment

        return updates

    def needs_window_update(self, stream_id: int) -> bool:
        return self._stream_windows.get(stream_id, self._initial_window_size) < self._window_update_threshold

    def get_window_update_increment(self, stream_id: int) -> int:
        if stream_id == 0:
            if self._connection_window_remaining < self._window_update_threshold:
                return self._initial_window_size - self._connection_window_remaining
            return 0
        else:
            current = self._stream_windows.get(stream_id, self._initial_window_size)
            if current < self._window_update_threshold:
                return self._initial_window_size - current
            return 0
