from typing import List, Tuple, Optional
from collections import deque

from .static_table import STATIC_TABLE
from .huffman import HuffmanEncoder, HuffmanDecoder


def _encode_integer(value: int, prefix_bits: int) -> bytes:
    prefix_max = (1 << prefix_bits) - 1
    result = bytearray()

    if value < prefix_max:
        result.append(value)
        return bytes(result)

    result.append(prefix_max)
    value -= prefix_max

    while value >= 128:
        result.append((value & 0x7F) | 0x80)
        value >>= 7

    result.append(value & 0x7F)
    return bytes(result)


def _decode_integer(data: bytes, prefix_bits: int, offset: int = 0) -> Tuple[int, int]:
    prefix_max = (1 << prefix_bits) - 1
    first_byte = data[offset]
    value = first_byte & prefix_max
    pos = offset + 1

    if value < prefix_max:
        return value, pos

    multiplier = 1
    while True:
        if pos >= len(data):
            raise ValueError("Truncated integer")
        byte = data[pos]
        pos += 1
        value += (byte & 0x7F) * multiplier
        multiplier *= 128
        if not (byte & 0x80):
            break

    return value, pos


def _encode_string_literal(value: str, use_huffman: bool = True) -> bytes:
    encoded = value.encode('utf-8')
    if use_huffman:
        encoded = HuffmanEncoder.encode(encoded)
        prefix = _encode_integer(len(encoded), 7)
        prefix = bytes([prefix[0] | 0x80]) + prefix[1:]
    else:
        prefix = _encode_integer(len(encoded), 7)
    return prefix + encoded


def _decode_string_literal(data: bytes, offset: int = 0) -> Tuple[str, int]:
    huffman = bool(data[offset] & 0x80)
    length, pos = _decode_integer(data, 7, offset)
    string_data = data[pos:pos + length]
    pos += length

    if huffman:
        decoded = HuffmanDecoder.decode(string_data)
    else:
        decoded = string_data

    return decoded.decode('utf-8'), pos


class DynamicTable:
    def __init__(self, max_size: int = 4096):
        self._table: deque = deque()
        self._max_size = max_size
        self._current_size = 0

    @property
    def max_size(self) -> int:
        return self._max_size

    @max_size.setter
    def max_size(self, new_size: int):
        self._max_size = new_size
        self._evict()

    @property
    def current_size(self) -> int:
        return self._current_size

    def __len__(self) -> int:
        return len(self._table)

    def __getitem__(self, index: int) -> Tuple[str, str]:
        if index < 1 or index > len(self._table):
            raise IndexError(f"Invalid dynamic table index: {index}")
        return self._table[index - 1]

    def insert(self, name: str, value: str):
        entry_size = len(name.encode('utf-8')) + len(value.encode('utf-8')) + 32
        self._table.appendleft((name, value))
        self._current_size += entry_size
        self._evict()

    def _evict(self):
        while self._current_size > self._max_size and self._table:
            name, value = self._table.pop()
            entry_size = len(name.encode('utf-8')) + len(value.encode('utf-8')) + 32
            self._current_size -= entry_size

    def entries(self) -> List[Tuple[str, str]]:
        return list(self._table)


class HPackEncoder:
    def __init__(self, dynamic_table_size: int = 4096):
        self._dynamic_table = DynamicTable(dynamic_table_size)
        self._static_index_cache: dict = {}
        self._build_static_cache()

    def _build_static_cache(self):
        for i, (name, value) in enumerate(STATIC_TABLE):
            if i == 0:
                continue
            if name not in self._static_index_cache:
                self._static_index_cache[name] = []
            self._static_index_cache[name].append((i, value))

    @property
    def dynamic_table(self) -> DynamicTable:
        return self._dynamic_table

    def set_max_dynamic_table_size(self, size: int):
        self._dynamic_table.max_size = size

    def _find_in_static_table(self, name: str, value: Optional[str] = None) -> Optional[int]:
        if name not in self._static_index_cache:
            return None
        if value is None:
            return self._static_index_cache[name][0][0]
        for idx, val in self._static_index_cache[name]:
            if val == value:
                return idx
        return self._static_index_cache[name][0][0]

    def _find_in_dynamic_table(self, name: str, value: Optional[str] = None) -> Optional[int]:
        static_len = len(STATIC_TABLE) - 1
        for i, (n, v) in enumerate(self._dynamic_table.entries()):
            if n == name:
                if value is None or v == value:
                    return static_len + i + 1
        return None

    def encode_headers(self, headers: List[Tuple[str, str]]) -> bytes:
        result = bytearray()
        for name, value in headers:
            result.extend(self._encode_header(name, value))
        return bytes(result)

    def _encode_header(self, name: str, value: str) -> bytes:
        name = name.lower()
        static_idx = self._find_in_static_table(name, value)
        dynamic_idx = self._find_in_dynamic_table(name, value)

        if static_idx and (STATIC_TABLE[static_idx][1] == value):
            return self._encode_indexed(static_idx)

        if dynamic_idx:
            return self._encode_indexed(dynamic_idx)

        static_name_idx = self._find_in_static_table(name)
        if static_name_idx:
            self._dynamic_table.insert(name, value)
            return self._encode_literal_with_indexing(static_name_idx, value)
        else:
            self._dynamic_table.insert(name, value)
            return self._encode_literal_new_name(name, value)

    def _encode_indexed(self, index: int) -> bytes:
        encoded = _encode_integer(index, 7)
        result = bytearray(encoded)
        result[0] |= 0x80
        return bytes(result)

    def _encode_literal_with_indexing(self, name_index: int, value: str) -> bytes:
        result = bytearray()
        index_encoded = _encode_integer(name_index, 6)
        result.append(index_encoded[0] | 0x40)
        result.extend(index_encoded[1:])
        result.extend(_encode_string_literal(value))
        return bytes(result)

    def _encode_literal_new_name(self, name: str, value: str) -> bytes:
        result = bytearray([0x40])
        result.extend(_encode_string_literal(name))
        result.extend(_encode_string_literal(value))
        return bytes(result)

    def encode_table_size_update(self, new_size: int) -> bytes:
        encoded = _encode_integer(new_size, 5)
        result = bytearray(encoded)
        result[0] |= 0x20
        return bytes(result)


class HPackDecoder:
    def __init__(self, dynamic_table_size: int = 4096, max_table_size: int = 4096):
        self._dynamic_table = DynamicTable(dynamic_table_size)
        self._max_table_size = max_table_size
        self._buffer = b''

    @property
    def dynamic_table(self) -> DynamicTable:
        return self._dynamic_table

    def set_max_table_size(self, size: int):
        self._max_table_size = size

    def decode(self, data: bytes) -> List[Tuple[str, str]]:
        headers = []
        pos = 0
        while pos < len(data):
            byte = data[pos]

            if byte & 0x80:
                index, pos = _decode_integer(data, 7, pos)
                name, value = self._get_header(index)
                headers.append((name, value))

            elif byte & 0x40:
                name_index, pos = _decode_integer(data, 6, pos)
                value, pos = _decode_string_literal(data, pos)
                if name_index == 0:
                    name = value
                    value, pos = _decode_string_literal(data, pos)
                else:
                    name, _ = self._get_header(name_index)
                self._dynamic_table.insert(name, value)
                headers.append((name, value))

            elif byte & 0x20:
                new_size, pos = _decode_integer(data, 5, pos)
                if new_size > self._max_table_size:
                    raise ValueError("Dynamic table size exceeds limit")
                self._dynamic_table.max_size = new_size

            else:
                name_index, pos = _decode_integer(data, 4, pos)
                value, pos = _decode_string_literal(data, pos)
                if name_index == 0:
                    name = value
                    value, pos = _decode_string_literal(data, pos)
                else:
                    name, _ = self._get_header(name_index)
                headers.append((name, value))

        return headers

    def _get_header(self, index: int) -> Tuple[str, str]:
        static_len = len(STATIC_TABLE) - 1
        if index <= static_len:
            return STATIC_TABLE[index]
        else:
            dyn_index = index - static_len
            return self._dynamic_table[dyn_index]
