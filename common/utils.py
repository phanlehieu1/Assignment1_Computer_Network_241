import random
import socket

# global variables
used_ports = []


def set_socket(port: int) -> socket.socket:
    '''
    This function creates a new UDP socket

    :param port: port number
    :return: A socket object with an unused port number
    '''
    sock = socket.socket(family=socket.AF_INET, type=socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(('localhost', port))
    used_ports.append(port)

    return sock


def free_socket(sock: socket.socket):
    '''
    This function free a socket to be able to be used by others

    :param sock: socket
    :return:
    '''
    used_ports.remove(sock.getsockname()[1])
    sock.close()


def generate_random_port() -> int:
    '''
    This function generates a new(unused) random port number

    :return: a random integer in range of [1024, 65535]
    '''
    available_ports = (1024, 65535)
    rand_port = random.randint(available_ports[0], available_ports[1])
    while rand_port in used_ports:
        rand_port = random.randint(available_ports[0], available_ports[1])

    return rand_port


def bencode(data):
    """
    Hàm bencode một cấu trúc dữ liệu Python (dict, list, int, str) thành bencode.
    """
    if isinstance(data, int):  # Số nguyên
        return f"i{data}e".encode()
    elif isinstance(data, bytes):  # Chuỗi nhị phân
        return f"{len(data)}:".encode() + data
    elif isinstance(data, str):  # Chuỗi
        return f"{len(data)}:".encode() + data.encode()
    elif isinstance(data, list):  # Danh sách
        return b"l" + b"".join(bencode(i) for i in data) + b"e"
    elif isinstance(data, dict):  # Từ điển
        encoded_items = []
        # Từ điển phải được sắp xếp theo thứ tự khóa
        for key, value in sorted(data.items()):
            encoded_items.append(bencode(key))
            encoded_items.append(bencode(value))
        return b"d" + b"".join(encoded_items) + b"e"
    else:
        raise TypeError("Không hỗ trợ kiểu dữ liệu này!")


class BitField:
    def __init__(self, size):
        """Khởi tạo bitfield với số lượng pieces."""
        self.size = size
        self.bits = bytearray((size + 7) // 8)  # Mỗi byte chứa 8 bits

    def set_piece(self, index):
        """Đánh dấu piece đã tải xong."""
        if 0 <= index < self.size:
            byte_index = index // 8
            bit_offset = index % 8
            self.bits[byte_index] |= (1 << (7 - bit_offset))

    def has_piece(self, index):
        """Kiểm tra piece đã tải chưa."""
        if 0 <= index < self.size:
            byte_index = index // 8
            bit_offset = index % 8
            return bool(self.bits[byte_index] & (1 << (7 - bit_offset)))

    def is_complete(self):
        """Kiểm tra đã tải đủ pieces chưa."""
        return all(bit == 0xFF for bit in self.bits[:-1]) and \
            self.bits[-1] & ((1 << (self.size % 8 or 8)) - 1) == \
            (1 << (self.size % 8 or 8)) - 1
