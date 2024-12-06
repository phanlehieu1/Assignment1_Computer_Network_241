import hashlib
import os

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

def create_torrent(file_path, tracker_url, piece_length=16384):
    """
    Creates a torrent file for the given file.

    Args:
        file_path: The path to the file to be included in the torrent.
        tracker_url: The URL of the tracker server.
        piece_length: The desired size of each piece (chunk) in bytes.
    """

    with open(file_path, "rb") as f:
        file_data = f.read()

    pieces = []
    for i in range(0, len(file_data), piece_length):
        piece = file_data[i:i + piece_length]
        pieces.append(hashlib.sha1(piece).digest())

    # Create metainfo dictionary
    metainfo = {
        "info": {
            "name": os.path.basename(file_path),  # File name
            "piece length": piece_length,
            "pieces": b"".join(pieces)
        },
        "announce": tracker_url
    }

    # Bencode the metainfo
    bencoded_metainfo = bencode(metainfo)

    # Calculate info hash
    info_hash = hashlib.sha1(bencoded_metainfo).hexdigest()

    # Save the torrent file with the content hash included in the name
    #torrent_file_name = f"{os.path.basename(file_path)}_{info_hash}.torrent"
    #with open(torrent_file_name, "wb") as torrent_file:
        #torrent_file.write(bencoded_metainfo)

    #print(f"Torrent file '{torrent_file_name}' created successfully.")
    return info_hash
    
def create_magnet_link(info_hash, tracker_url):
    """
    Creates a magnet link for the torrent.

    Args:
        info_hash: The info hash of the torrent.
        tracker_url: The URL of the tracker server.
    """
    magnet_link = f"magnet:?xt=urn:btih:{info_hash}&tr={tracker_url}"
    print(f"Magnet link: {magnet_link}")
    return magnet_link
