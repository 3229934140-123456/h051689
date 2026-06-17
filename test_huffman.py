import sys
sys.path.insert(0, '.')

from http2.hpack.huffman import REQUEST_CODES, REQUEST_CODES_LENGTH, HuffmanEncoder, HuffmanDecoder


def get_code(sym):
    return REQUEST_CODES[sym], REQUEST_CODES_LENGTH[sym]


def test_code(sym, expected_code, expected_len):
    code, length = get_code(sym)
    ok = code == expected_code and length == expected_len
    sym_repr = chr(sym) if 32 <= sym < 127 else f'0x{sym:02x}'
    print(f"  {sym_repr:5s}: code=0x{code:x} len={length} "
          f"{'OK' if ok else f'FAIL (expected 0x{expected_code:x}, {expected_len})'}")
    return ok


def main():
    print("Verifying Huffman codes...")
    
    known_codes = [
        (0x00, 0x1ff8, 13),
        (0x20, 0x14, 6),       # space
        (0x21, 0x3f8, 10),     # !
        (0x2f, 0x18, 6),       # /
        (0x30, 0x0, 5),        # 0
        (0x31, 0x1, 5),        # 1
        (0x32, 0x2, 5),        # 2
        (0x41, 0x21, 6),       # A
        (0x61, 0x3, 5),        # a
    ]
    
    all_ok = True
    for sym, code, length in known_codes:
        if not test_code(sym, code, length):
            all_ok = False
    
    print()
    
    if all_ok:
        print("All known codes match!")
    else:
        print("Some codes don't match!")
        return
    
    print(f"\nTotal symbols: {len(REQUEST_CODES)} (including EOS)")
    print(f"EOS symbol (256): code=0x{REQUEST_CODES[256]:x} len={REQUEST_CODES_LENGTH[256]}")
    
    print("\nTesting roundtrip...")
    test_strings = [
        b"GET",
        b"POST",
        b"/",
        b"https",
        b"example.com",
        b"text/html",
        b"Hello World",
        b"application/json",
        b"content-length",
        b":method",
        b":path",
        b":authority",
        b":scheme",
        b":status",
    ]
    
    all_ok = True
    for s in test_strings:
        encoded = HuffmanEncoder.encode(s)
        try:
            decoded = HuffmanDecoder.decode(encoded)
            ok = s == decoded
            if ok:
                ratio = (1 - len(encoded) / len(s)) * 100 if len(s) > 0 else 0
                print(f"  {s.decode():25s} -> {len(encoded):3d} bytes ({ratio:5.1f}% saved) -> OK")
            else:
                print(f"  {s.decode():25s} -> {len(encoded):3d} bytes -> FAIL")
                print(f"    expected: {s.hex()}")
                print(f"    got:      {decoded.hex()}")
                all_ok = False
        except Exception as e:
            print(f"  {s.decode():25s} -> {len(encoded):3d} bytes -> ERROR: {e}")
            all_ok = False
    
    print()
    if all_ok:
        print("All roundtrip tests passed!")
    else:
        print("Some roundtrip tests failed!")


if __name__ == "__main__":
    main()
