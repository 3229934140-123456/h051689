import sys
sys.path.insert(0, '.')

from http2.hpack.huffman import HuffmanEncoder, HuffmanDecoder


def test_simple():
    print("Testing simple Huffman encoding/decoding...")

    test_cases = [
        b"GET",
        b"POST",
        b"/",
        b"https",
        b"example.com",
        b"text/html",
        b"Hello World",
    ]

    for test in test_cases:
        encoded = HuffmanEncoder.encode(test)
        decoded = HuffmanDecoder.decode(encoded)
        status = "OK" if test == decoded else "FAIL"
        print(f"  {test.decode():20s} -> {len(encoded):3d} bytes -> {decoded.decode():20s} [{status}]")
        if test != decoded:
            print(f"    Original: {test.hex()}")
            print(f"    Decoded:  {decoded.hex()}")


def test_hpack_static():
    from http2.hpack import HPackEncoder, HPackDecoder

    print("\nTesting HPACK static table...")

    headers = [
        (":method", "GET"),
        (":scheme", "https"),
        (":path", "/"),
    ]

    encoder = HPackEncoder()
    decoder = HPackDecoder()

    encoded = encoder.encode_headers(headers)
    print(f"  Headers: {headers}")
    print(f"  Encoded: {len(encoded)} bytes - {encoded.hex()}")

    decoded = decoder.decode(encoded)
    print(f"  Decoded: {decoded}")

    if decoded == headers:
        print("  [OK]")
    else:
        print("  [FAIL]")


def test_hpack_dynamic():
    from http2.hpack import HPackEncoder, HPackDecoder

    print("\nTesting HPACK with dynamic table...")

    headers = [
        (":method", "GET"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/index.html"),
        ("accept", "text/html"),
    ]

    encoder = HPackEncoder()
    decoder = HPackDecoder()

    # First request
    encoded1 = encoder.encode_headers(headers)
    decoded1 = decoder.decode(encoded1)
    print(f"  First request: {len(encoded1)} bytes")
    print(f"  Decoded: {decoded1}")
    print(f"  Dynamic table size: {len(decoder.dynamic_table)} entries")

    # Second request (same headers, should be smaller)
    encoded2 = encoder.encode_headers(headers)
    decoded2 = decoder.decode(encoded2)
    print(f"\n  Second request: {len(encoded2)} bytes")
    print(f"  Decoded: {decoded2}")

    if decoded1 == headers and decoded2 == headers:
        print("  [OK]")
    else:
        print("  [FAIL]")


if __name__ == "__main__":
    test_simple()
    test_hpack_static()
    test_hpack_dynamic()
