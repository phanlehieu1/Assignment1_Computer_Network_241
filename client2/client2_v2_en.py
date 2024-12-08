import hashlib  # Thư viện để tạo hash
import json
import os
import socket
import threading
from threading import Thread, Timer
import time
import base64
from operator import itemgetter
from itertools import groupby

from common.utils import generate_random_port
from common.utils import set_socket
from common.utils import free_socket
from common.torrent import TorrentMetaInfo
from common.utils import BitField


class Client:
    def __init__(self, tracker_host='192.168.1.172', tracker_port=5000, peer_id="peer0", port=6000, client_folder="client1"):
        self.tracker_host = tracker_host
        self.tracker_port = tracker_port
        self.peer_id = peer_id
        self.port = port
        self.downloaded = 0
        self.downloaded_files = {}  # new
        self.peers = []
        self.keepalive_interval = 60
        self.is_running = True
        self.client_folder = client_folder  # Thư mục dành riêng cho client

        # Khởi tạo thư mục nếu chưa tồn tại
        self.local_folder = os.path.join(self.client_folder, "local")
        self.repo_folder = os.path.join(self.client_folder, "repo")

        if not os.path.exists(self.local_folder):
            os.makedirs(self.local_folder)
        if not os.path.exists(self.repo_folder):
            os.makedirs(self.repo_folder)

        # Tạo socket để lắng nghe yêu cầu từ các peer khác
        self.upload_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.upload_socket.bind(('0.0.0.0', self.port))
        self.upload_socket.listen(5)
        print(
            f"{self.peer_id} listening on port {self.port}.")

        # Tạo socket lâu dài cho kết nối keepalive
        self.keepalive_socket = socket.socket(
            socket.AF_INET, socket.SOCK_STREAM)
        self.keepalive_socket.connect((self.tracker_host, self.tracker_port))
        print(
            f"{self.peer_id} keepalive with tracker on port {self.tracker_port}.")

        self.download_threads = {}  # Thêm dict để theo dõi các thread download
        self.piece_manager = {}  # Dict lưu bitfield cho mỗi file đang tải
        self.piece_data = {}     # Dict lưu dữ liệu pieces đã tải

    def calculate_info_hash(self, file_name):
        """Tính mã hash cho tên file dùng hàm SHA-1."""
        return hashlib.sha1(file_name.encode()).hexdigest()

    def send_request(self, event, info_hash):
        """Gửi yêu cầu đến Tracker với sự kiện cụ thể."""
        try:
            request = {
                "info_hash": info_hash,
                "peer_id": self.peer_id,
                "port": self.port,
                "downloaded": self.downloaded,
                "event": event
            }

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((self.tracker_host, self.tracker_port))
                sock.sendall(json.dumps(request).encode())

                # Nhận phản hồi từ Tracker
                response = sock.recv(4096).decode()
                if not response:
                    print("No response from tracker")
                    return {}

                try:
                    response_data = json.loads(response)
                    # Thêm tên file vào thông tin peer
                    if "peers" in response_data:
                        for peer in response_data["peers"]:
                            peer["name"] = self._get_filename_from_hash(
                                info_hash)
                    return response_data
                except json.JSONDecodeError as e:
                    print(f"Error decoding JSON: {e}")
                    return {}

        except Exception as e:
            print(f"Error sending request to tracker: {e}")
            return {}

    def upload(self, path, is_folder=False):
        """Đăng ký file hoặc folder với Tracker để chia sẻ."""
        full_path = os.path.join(self.local_folder, path)

        if not os.path.exists(full_path):
            print(f"'{path}' not found in local folder.")
            return

        # Tạo torrent metadata
        torrent = TorrentMetaInfo()
        tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
        info_hash = torrent.create_torrent(full_path, tracker_url)

        # Copy files to repo
        dest_path = os.path.join(self.repo_folder, os.path.basename(path))
        if is_folder:
            self._copy_directory(full_path, dest_path)
        else:
            with open(full_path, "rb") as src, open(dest_path, "wb") as dst:
                dst.write(src.read())

        print("Hash of torrent:", info_hash)
        response = self.send_request("started", info_hash)
        self.peers = response.get("peers", [])
        print(f"'{path}' registered to share with peers.")

        magnet_link = torrent.get_magnet_link(tracker_url)
        print(f"Magnet link: {magnet_link}")

    def _copy_directory(self, src, dst):
        """Copy entire directory structure."""
        if not os.path.exists(dst):
            os.makedirs(dst)
        for item in os.listdir(src):
            s = os.path.join(src, item)
            d = os.path.join(dst, item)
            if os.path.isdir(s):
                self._copy_directory(s, d)
            else:
                with open(s, "rb") as src_file, open(d, "wb") as dst_file:
                    dst_file.write(src_file.read())

    def ask_file_size(self, filename: str, file_owner: dict):
        """Hỏi kích thước file từ một peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((file_owner['ip'], file_owner['port']))

                # Gửi request dạng JSON với type
                request = {
                    "type": "get_file_size",
                    "filename": filename
                }
                sock.sendall(json.dumps(request).encode())

                # Nhận và parse response
                response = json.loads(sock.recv(1024).decode())
                if response.get("status") == "ok":
                    return response.get("size")
                else:
                    print(
                        f"error asking file size from {file_owner['peer_id']}: {response.get('message')}")
                    return -1
        except Exception as e:
            print(
                f"error asking file size from {file_owner['peer_id']}: {e}")
            return -1

    def receive_chunk(self, filename: str, range: tuple, file_owner: dict):
        """Nhận một chunk của file từ peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((file_owner['ip'], file_owner['port']))

                request = {
                    "type": "get_chunk",
                    "filename": filename,
                    "range": range
                }

                print(
                    f"\nDownloading chunk from {file_owner['peer_id']} (range: {range[0]}-{range[1]})")
                sock.sendall(json.dumps(request).encode())

                # Nhận response theo từng phần
                buffer_size = 8192  # 8KB buffer
                response_data = b""
                while True:
                    chunk = sock.recv(buffer_size)
                    if not chunk:
                        break
                    response_data += chunk

                try:
                    response = json.loads(response_data.decode())
                    if response.get("status") == "ok":
                        chunk_data = {
                            "range": range,
                            "data": response.get("data"),
                            "encoding": "base64"  # Luôn sử dụng base64
                        }
                        if filename not in self.downloaded_files:
                            self.downloaded_files[filename] = []
                        self.downloaded_files[filename].append(chunk_data)
                        return True
                    else:
                        print(
                            f"Error from {file_owner['peer_id']}: {response.get('message')}")
                        return False
                except json.JSONDecodeError as e:
                    print(
                        f"Error decoding JSON from {file_owner['peer_id']}: {e}")
                    return False

        except Exception as e:
            print(f"Error from {file_owner['peer_id']}: {e}")
            return False

    def sort_downloaded_chunks(self, filename: str) -> list:
        sort_result_by_range = sorted(self.downloaded_files[filename],
                                      key=itemgetter("range"))
        group_by_range = groupby(sort_result_by_range,
                                 key=lambda i: i["range"])
        sorted_downloaded_chunks = []
        for key, value in group_by_range:
            value_sorted_by_idx = sorted(value, key=itemgetter("idx"))
            sorted_downloaded_chunks.append(value_sorted_by_idx)

        return sorted_downloaded_chunks

    def split_file_owners(self, file_owners: list, filename: str, file_size: int = None):
        """Chia danh sách peers để tải file."""
        try:
            # Lọc ra các peer khác, không bao gồm chính mình
            owners = [
                owner for owner in file_owners if owner['peer_id'] != self.peer_id]

            if len(owners) == 0:
                print(f"No one has {filename}")
                return

            # Chỉ sử dụng tối đa 5 peers
            to_be_used_owners = owners[:5]
            print(
                f"Will download from {len(to_be_used_owners)} peers: {[owner['peer_id'] for owner in to_be_used_owners]}")

            # Nếu không có file_size, lấy từ peer đầu tiên
            if file_size is None:
                file_size = self.ask_file_size(
                    filename=filename, file_owner=to_be_used_owners[0])
                if file_size == -1:
                    print("Can't get file size")
                    return

            if file_size == 0:
                print("File is empty")
                return

            # Chia file thành các phần cho từng peer
            step = file_size / len(to_be_used_owners)
            chunks_ranges = [(round(step*i), round(step*(i+1)))
                             for i in range(len(to_be_used_owners))]

            # Tạo thread cho mỗi peer để tải song song
            neighboring_peers_threads = []
            for idx, owner in enumerate(to_be_used_owners):
                t = threading.Thread(
                    target=self.receive_chunk,
                    args=(filename, chunks_ranges[idx], owner)
                )
                t.daemon = True
                t.start()
                neighboring_peers_threads.append(t)

            # Đợi tất cả thread hoàn thành
            for t in neighboring_peers_threads:
                t.join()

        except Exception as e:
            print(f"Error splitting file owners: {e}")

    def download(self, magnet_link):
        """Download file từ magnet link."""
        try:
            # Parse magnet link
            magnet_info = TorrentMetaInfo.parse_magnet_link(magnet_link)
            info_hash = magnet_info["info_hash"]
            file_name = magnet_info["name"]  # Lấy tên file từ magnet link

            print(f"Starting download '{file_name}'...")

            # Tạo thread mới để tải file
            download_thread = Thread(
                target=self._download_single_file,
                # Truyền thêm magnet_info
                args=(file_name, info_hash, magnet_info),
                daemon=True
            )
            self.download_threads[file_name] = download_thread
            download_thread.start()

        except Exception as e:
            print(f"Error starting download: {e}")

    def _distribute_pieces(self, num_pieces, peers):
        """Phân phối pieces cho các peers."""
        assignments = {}
        # Sử dụng peer_id làm key thay vì cả dict peer
        for peer in peers:
            assignments[peer['peer_id']] = []

        # Phân phối pieces theo round-robin
        for piece_index in range(num_pieces):
            peer = peers[piece_index % len(peers)]
            assignments[peer['peer_id']].append(piece_index)

        # In thông tin phân phối
        for peer_id, pieces in assignments.items():
            print(f"Peer {peer_id} will download pieces: {pieces}")

        # Trả về dict với cấu trúc {peer_id: (peer_dict, piece_indices)}
        return {peer_id: (next(p for p in peers if p['peer_id'] == peer_id), pieces)
                for peer_id, pieces in assignments.items()}

    def _download_single_file(self, file_name, info_hash, magnet_info):
        """Hàm mới để xử lý tải một file đơn trong thread riêng."""
        try:
            print(f"Starting download '{file_name}'...")

            # Lấy danh sách peers từ tracker
            response = self.send_request("get_peers", info_hash)
            peers = response.get("peers", [])
            if not peers:
                print("No peers have this file.")
                return
            print(f"Find {len(peers)} peers have this file")

            # Thêm thông tin file vào peers
            for peer in peers:
                peer["name"] = file_name

            # Lấy thông tin torrent từ peer đầu tiên
            print(
                f"Getting torrent info from {peers[0]['peer_id']}...")
            torrent_info = self._get_torrent_info(peers[0], info_hash)
            if not torrent_info:
                print("Can't get torrent info")
                return

            # Khởi tạo piece manager
            num_pieces = len(torrent_info["pieces"])
            print(f"Got torrent info: {num_pieces} pieces")
            self.piece_manager[file_name] = BitField(num_pieces)
            self.piece_data[file_name] = [None] * num_pieces
            print(f"{num_pieces} pieces initialized")

            # Phân phối pieces cho các peers
            piece_assignments = self._distribute_pieces(num_pieces, peers)

            # Tải pieces song song từ các peers được phân công
            piece_threads = []
            for peer_id, (peer, piece_indices) in piece_assignments.items():
                for piece_index in piece_indices:
                    thread = Thread(
                        target=self._download_piece,
                        args=(file_name, piece_index, [peer], torrent_info),
                        daemon=True
                    )
                    piece_threads.append(thread)
                    thread.start()
                    print(
                        f"Create thread to download piece {piece_index} from {peer_id}")

            print(f"{len(piece_threads)} threads created")

            # Đợi và theo dõi tiến độ tải
            while True:
                completed_pieces = sum(1 for i in range(num_pieces)
                                       if self.piece_manager[file_name].has_piece(i))
                print(
                    f": {completed_pieces}/{num_pieces} pieces ({(completed_pieces/num_pieces)*100:.1f}%)")

                # Kiểm tra xem tất cả pieces đã ho��n thành chưa
                if completed_pieces == num_pieces:
                    print("All pieces downloaded, assembling file...")
                    self._assemble_file(file_name, torrent_info)
                    print(f"Assembled file: {file_name}")
                    self.send_request("completed", info_hash)
                    break
                elif all(not thread.is_alive() for thread in piece_threads):
                    # Nếu tất cả threads đã kết thúc nhưng chưa đủ pieces
                    missing_pieces = [i for i in range(num_pieces)
                                      if not self.piece_manager[file_name].has_piece(i)]
                    if missing_pieces:
                        print(
                            f"Can't download enough pieces for '{file_name}'")
                        print(f"Missing pieces: {missing_pieces}")
                    else:
                        print("All pieces downloaded, assembling file...")
                        self._assemble_file(file_name, torrent_info)
                        print(f"Merged file: {file_name}")
                        self.send_request("completed", info_hash)
                    break
                time.sleep(1)

        except Exception as e:
            print(f"Error downloading {file_name}: {e}")
            import traceback
            traceback.print_exc()
        finally:
            # Cleanup
            if file_name in self.piece_manager:
                del self.piece_manager[file_name]
            if file_name in self.piece_data:
                del self.piece_data[file_name]

    def _download_piece(self, file_name, piece_index, peers, torrent_info):
        """Tải một piece từ peers được phân công."""
        piece_length = torrent_info["piece length"]
        file_size = torrent_info["length"]

        # Tính offset và length cho piece cuối
        start_offset = piece_index * piece_length
        if piece_index == len(torrent_info["pieces"]) - 1:
            piece_length = file_size - start_offset

        for peer in peers:  # Giờ chỉ có một peer được phân công
            try:
                print(
                    f"Downloanding piece {piece_index} from {peer['peer_id']}...")
                piece_data = self._request_piece(
                    peer,
                    file_name,
                    start_offset,
                    piece_length
                )

                if piece_data:
                    # Verify piece hash
                    piece_hash = hashlib.sha1(piece_data).digest()
                    if piece_hash == torrent_info["pieces"][piece_index]:
                        print(
                            f"Piece {piece_index} downloaded and verified from {peer['peer_id']}")
                        self.piece_data[file_name][piece_index] = piece_data
                        self.piece_manager[file_name].set_piece(piece_index)
                        return True
                    else:
                        print(
                            f"Piece {piece_index} verify failed from {peer['peer_id']}")
                else:
                    print(
                        f"No data received for piece {piece_index} from {peer['peer_id']}")

            except Exception as e:
                print(
                    f"Error downloading piece {piece_index} from {peer['peer_id']}: {e}")
                continue

        print(f"Can't download piece {piece_index} from assigned peer")
        return False

    def _request_piece(self, peer, file_name, offset, length):
        """Gửi request lấy piece từ peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                request = {
                    "type": "get_piece",
                    "filename": file_name,
                    "offset": offset,
                    "length": length
                }
                sock.sendall(json.dumps(request).encode())

                # Nhận response với timeout
                sock.settimeout(10)  # Thêm timeout 10 giây
                response_data = b""
                while True:
                    try:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        response_data += chunk
                    except socket.timeout:
                        print("Timeout when receiving response")
                        break

                if response_data:
                    response = json.loads(response_data.decode())
                    if response.get("status") == "ok":
                        piece_data = base64.b64decode(response["data"])
                        print(
                            f"Received piece data: {len(piece_data)} bytes")
                        return piece_data
                    else:
                        print(f"Error from peer: {response.get('message')}")
                else:
                    print("Can't receive response data")

        except Exception as e:
            print(f"Error requesting piece: {e}")
            import traceback
            traceback.print_exc()
        return None

    def _assemble_file(self, file_name, torrent_info):
        """Ghép các pieces thành file hoàn chỉnh."""
        output_path = os.path.join(self.repo_folder, file_name)
        with open(output_path, 'wb') as f:
            for piece_data in self.piece_data[file_name]:
                if piece_data:
                    f.write(piece_data)

    def _get_torrent_info(self, peer, info_hash, filename=None):
        """Get torrent metadata from peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))

                # Sử dụng filename từ tham số hoặc từ peer info
                if filename is None:
                    filename = peer.get('name')
                if not filename:
                    print("No filename in peer info")
                    return None

                print(f"Requesting torrent info for file: {filename}")
                request = {
                    "type": "get_torrent_info",
                    "info_hash": info_hash,
                    "filename": filename
                }

                # Gửi request
                sock.sendall(json.dumps(request).encode())

                # Nhận response
                response_data = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    response_data += chunk

                if not response_data:
                    print("Can't receive response from peer")
                    return None

                response = json.loads(response_data.decode())
                print(f"Received response: {response}")  # Debug print

                if response.get("status") == "ok":
                    info = response.get("info")
                    # Convert hex strings back to bytes
                    info["pieces"] = [bytes.fromhex(p) for p in info["pieces"]]
                    return info
                else:
                    print(f"Error: {response.get('message')}")
                    return None

        except Exception as e:
            print(f"Error getting torrent info: {e}")
            import traceback
            traceback.print_exc()
            return None

    def _get_filename_from_hash(self, info_hash):
        """Get filename from info_hash by checking repo directory."""
        try:
            for filename in os.listdir(self.repo_folder):
                file_path = os.path.join(self.repo_folder, filename)
                if os.path.isfile(file_path):
                    torrent = TorrentMetaInfo()
                    tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
                    test_hash = torrent.create_torrent(file_path, tracker_url)
                    if test_hash == info_hash:
                        return filename
            return None
        except Exception as e:
            print(f"Error getting filename from hash: {e}")
            return None

    def _download_file(self, file_path, file_size, peers, folder_name=None):
        """Download một file từ peers."""
        try:
            # Xác định đường dẫn đích
            if folder_name:
                dest_path = os.path.join(
                    self.repo_folder, folder_name, file_path)
                # Đảm bảo thư mục cha tồn tại
                os.makedirs(os.path.dirname(dest_path), exist_ok=True)
            else:
                dest_path = os.path.join(self.repo_folder, file_path)

            print(
                f"Will download from {len(peers)} peers: {[p['peer_id'] for p in peers]}")

            # Tạo torrent info cho file
            full_path = os.path.join(
                folder_name, file_path) if folder_name else file_path
            info_hash = self.calculate_info_hash(full_path)

            # Lấy thông tin torrent từ peer đầu tiên
            print(
                f"Getting torrent info from {peers[0]['peer_id']}...")
            torrent_info = self._get_torrent_info(
                peers[0], info_hash, full_path)
            if not torrent_info:
                print("Can't get torrent info")
                return False

            # Tạo magnet info cho file trong folder
            magnet_info = {
                "info_hash": info_hash,
                "name": full_path,
                "length": file_size
            }

            # Khởi tạo piece manager và piece data cho file này
            num_pieces = len(torrent_info["pieces"])
            self.piece_manager[full_path] = BitField(num_pieces)
            self.piece_data[full_path] = [None] * num_pieces

            # Phân phối pieces cho các peers
            piece_assignments = self._distribute_pieces(num_pieces, peers)

            # Tải pieces song song từ các peers được phân công
            piece_threads = []
            for peer_id, (peer, piece_indices) in piece_assignments.items():
                for piece_index in piece_indices:
                    thread = Thread(
                        target=self._download_piece,
                        args=(full_path, piece_index, [peer], torrent_info),
                        daemon=True
                    )
                    piece_threads.append(thread)
                    thread.start()

            # Đợi và theo dõi tiến độ tải
            while True:
                completed_pieces = sum(1 for i in range(num_pieces)
                                       if self.piece_manager[full_path].has_piece(i))
                print(
                    f"Progress: {completed_pieces}/{num_pieces} pieces ({(completed_pieces/num_pieces)*100:.1f}%)")

                if completed_pieces == num_pieces:
                    print("All pieces downloaded, assembling file...")
                    self._assemble_file(full_path, torrent_info)
                    print(f"Merged file: {file_path}")
                    return True
                elif all(not thread.is_alive() for thread in piece_threads):
                    print(f"Can't download enough pieces for '{file_path}'")
                    return False
                time.sleep(1)

        except Exception as e:
            print(f"Error downloading file: {e}")
            import traceback
            traceback.print_exc()
            return False
        finally:
            # Cleanup
            if full_path in self.piece_manager:
                del self.piece_manager[full_path]
            if full_path in self.piece_data:
                del self.piece_data[full_path]

    def download_from_peer(self, peer, file_name):
        """Kết nối và tải file từ một peer cụ thể."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                sock.sendall(file_name.encode())  # Yêu cầu file từ peer

                # Nhận phản dữ liệu đầu tiên và kiểm tra nếu là lỗi
                first_chunk = sock.recv(1024)
                if first_chunk == b"ERROR: File not found":
                    print(
                        f"Peer {peer['peer_id']} dont have '{file_name}'.")
                    return False

                # Mở file và bắt đầu ghi khi không có lỗi
                with open(os.path.join(self.local_folder, file_name), "wb") as f:
                    f.write(first_chunk)

                    # Tiếp tục nhận d liệu và ghi vào file
                    while True:
                        data = sock.recv(1024)
                        if not data:
                            break
                        f.write(data)

            return True
        except Exception as e:
            print(f"Error downloading from {peer['peer_id']}: {e}")
            return False

    def handle_peer_requests(self):
        """Xử lý các yêu cầu từ peer khác."""
        while self.is_running:
            try:
                peer_socket, peer_address = self.upload_socket.accept()
                request_data = peer_socket.recv(1024).decode()
                request = json.loads(request_data)
                request_type = request.get("type")

                if request_type == "get_folder_structure":
                    folder_name = request.get("folder_name")
                    folder_path = os.path.join(self.repo_folder, folder_name)

                    if not os.path.exists(folder_path) or not os.path.isdir(folder_path):
                        response = {
                            "status": "error",
                            "message": f"Folder not found: {folder_name}"
                        }
                    else:
                        structure = []
                        for root, _, files in os.walk(folder_path):
                            for file in files:
                                full_path = os.path.join(root, file)
                                rel_path = os.path.relpath(
                                    full_path, folder_path)
                                structure.append({
                                    "path": rel_path,
                                    "size": os.path.getsize(full_path)
                                })
                        response = {
                            "status": "ok",
                            "structure": structure
                        }
                    peer_socket.sendall(json.dumps(response).encode())

                elif request_type == "get_piece":
                    filename = request.get("filename")
                    offset = request.get("offset")
                    length = request.get("length")

                    # Kiểm tra các tham số
                    if not all([filename, offset is not None, length is not None]):
                        response = {
                            "status": "error",
                            "message": "Missing required parameters"
                        }
                    else:
                        file_path = os.path.join(
                            self.repo_folder, os.path.basename(filename))
                        if os.path.exists(file_path):
                            with open(file_path, "rb") as f:
                                f.seek(offset)
                                piece_data = f.read(length)
                                response = {
                                    "status": "ok",
                                    "data": base64.b64encode(piece_data).decode()
                                }
                                print(
                                    f"Sending piece data: {len(piece_data)} bytes")
                        else:
                            response = {
                                "status": "error",
                                "message": f"File not found: {filename}"
                            }

                    peer_socket.sendall(json.dumps(response).encode())

                elif request_type == "get_torrent_info":
                    info_hash = request.get("info_hash")
                    filename = request.get("filename")

                    # Kiểm tra tham số
                    if not all([info_hash, filename]):
                        response = {
                            "status": "error",
                            "message": "Missing required parameters"
                        }
                        peer_socket.sendall(json.dumps(response).encode())
                        continue

                    # Xử lý đường dẫn file an toàn
                    file_path = os.path.join(
                        self.repo_folder, os.path.basename(filename))
                    if os.path.exists(file_path):
                        torrent = TorrentMetaInfo()
                        tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
                        torrent.create_torrent(file_path, tracker_url)

                        response = {
                            "status": "ok",
                            "info": {
                                "name": torrent.info["name"],
                                "length": torrent.info["length"],
                                "piece length": torrent.info["piece length"],
                                "pieces": [p.hex() for p in torrent.info["pieces"]]
                            }
                        }
                    else:
                        response = {
                            "status": "error",
                            "message": f"File not found: {filename}"
                        }

                    peer_socket.sendall(json.dumps(response).encode())

                elif request_type == "get_file_size":
                    filename = request.get("filename")

                    # Kiểm tra tham số
                    if not filename:
                        response = {
                            "status": "error",
                            "message": "Missing filename"
                        }
                        peer_socket.sendall(json.dumps(response).encode())
                        continue

                    # Xử lý đường dẫn file an toàn
                    file_path = os.path.join(
                        self.repo_folder, os.path.basename(filename))
                    if os.path.exists(file_path):
                        response = {
                            "status": "ok",
                            "size": os.path.getsize(file_path)
                        }
                    else:
                        response = {
                            "status": "error",
                            "message": f"File not found: {filename}"
                        }

                    peer_socket.sendall(json.dumps(response).encode())

            except Exception as e:
                print(f"Lỗi khi xử lý yêu cầu từ peer: {e}")
                import traceback
                traceback.print_exc()
                try:
                    response = {
                        "status": "error",
                        "message": str(e)
                    }
                    peer_socket.sendall(json.dumps(response).encode())
                except:
                    pass
            finally:
                peer_socket.close()

    def send_file_to_peer(self, peer_socket):
        """Gửi file hoặc thông tin folder cho một peer yêu cầu."""
        try:
            request_data = peer_socket.recv(1024).decode()
            request = json.loads(request_data)

            if request.get("type") == "get_piece":
                filename = request.get("filename")
                offset = request.get("offset")
                length = request.get("length")

                file_path = os.path.join(self.repo_folder, filename)
                if os.path.exists(file_path):
                    with open(file_path, "rb") as f:
                        f.seek(offset)
                        piece_data = f.read(length)
                        response = {
                            "status": "ok",
                            "data": base64.b64encode(piece_data).decode()
                        }
                else:
                    response = {
                        "status": "error",
                        "message": "File not found"
                    }

                peer_socket.sendall(json.dumps(response).encode())
        except Exception as e:
            print(f"Error handling peer request: {e}")
            response = {
                "status": "error",
                "message": str(e)
            }
            try:
                peer_socket.sendall(json.dumps(response).encode())
            except:
                pass
        finally:
            peer_socket.close()

    def stop(self, file_name):
        """Ngừng chia sẻ file với Tracker."""
        info_hash = self.calculate_info_hash(file_name)
        response = self.send_request("stopped", info_hash)
        print("Stopped sharing file.")

    def send_keepalive(self):
        """Gửi tín hiệu keepalive định kỳ đến Tracker qua kết nối lâu dài."""
        while self.is_running:
            time.sleep(self.keepalive_interval)
            keepalive_request = {
                "peer_id": self.peer_id,
                "port": self.port,
                "event": "keepalive"
            }
            self.keepalive_socket.sendall(
                json.dumps(keepalive_request).encode())
            print("Sent keepalive to Tracker.")

    def cmd_interface(self):
        """Giao diện dòng lệnh cho client."""
        keepalive_thread = threading.Thread(
            target=self.send_keepalive, daemon=True)
        keepalive_thread.start()

        listen_thread = threading.Thread(
            target=self.handle_peer_requests, daemon=True)
        listen_thread.start()

        while True:
            print("\nSelect action:")
            print("1. Upload file")
            print("2. Upload folder")
            print("3. Download file/folder")
            print("4. Stop sharing")
            print("5. Show download status")  # Thêm option mới
            print("6. Exit")
            choice = input("Enter your choice (1-6): ")

            if choice == "1":
                file_name = input("Enter filename to upload: ")
                self.upload(file_name, is_folder=False)
            elif choice == "2":
                folder_name = input("Enter folder name to upload: ")
                self.upload_folder(folder_name)
            elif choice == "3":
                magnet = input("Enter magnet link to download: ")
                if "is_folder=1" in magnet:
                    self.download_folder(magnet)
                else:
                    self.download(magnet)
            elif choice == "4":
                name = input("Enter filename/folder to stop sharing: ")
                self.stop(name)
            elif choice == "5":
                self._show_download_status()  # Thêm phương thức mới
            elif choice == "6":
                print("Exiting...")
                self.is_running = False
                break
            else:
                print("Invalid choice.")

    def _get_filename_from_hash(self, info_hash):
        """Get filename from info_hash by checking repo directory."""
        for filename in os.listdir(self.repo_folder):
            file_path = os.path.join(self.repo_folder, filename)
            if os.path.isfile(file_path):
                torrent = TorrentMetaInfo()
                tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
                test_hash = torrent.create_torrent(file_path, tracker_url)
                if test_hash == info_hash:
                    return filename
        return None

    def upload_folder(self, folder_name):
        """Upload một folder để chia sẻ."""
        try:
            full_path = os.path.join(self.local_folder, folder_name)
            if not os.path.exists(full_path) or not os.path.isdir(full_path):
                print(f"'{folder_name}' not found or not a folder.")
                return

            # Tạo torrent metadata cho folder
            torrent = TorrentMetaInfo()
            tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
            info_hash = torrent.create_torrent(full_path, tracker_url)

            # Copy folder vào repo
            dest_path = os.path.join(self.repo_folder, folder_name)
            self._copy_directory(full_path, dest_path)

            print("Hash of torrent:", info_hash)
            response = self.send_request("started", info_hash)
            self.peers = response.get("peers", [])
            print(f"'{folder_name}' registered to share.")

            magnet_link = torrent.get_magnet_link(tracker_url)
            print(f"Magnet link: {magnet_link}")
            return magnet_link

        except Exception as e:
            print(f"Error uploading folder: {e}")
            return None

    def download_folder(self, magnet_link):
        """Download một folder từ magnet link."""
        try:
            # Parse magnet link
            magnet_info = TorrentMetaInfo.parse_magnet_link(magnet_link)
            info_hash = magnet_info["info_hash"]
            folder_name = magnet_info["name"]

            print(f"Starting download '{folder_name}'...")

            # Kiểm tra folder đã tn tại
            dest_path = os.path.join(self.repo_folder, folder_name)
            if os.path.exists(dest_path):
                print(f"Folder '{folder_name}' already exists.")
                return False

            # Lấy danh sách peer từ tracker
            response = self.send_request("get_peers", info_hash)
            peers = response.get("peers", [])
            if not peers:
                print("No peer has this folder.")
                return False

            print(
                f" Will download from {len(peers)} peers: {[p['peer_id'] for p in peers]}")

            # Lấy cấu trúc folder từ peer đầu tiên
            folder_structure = self._get_folder_structure(
                peers[0], folder_name)
            if not folder_structure:
                print("Can't get folder structure.")
                return False

            # Tạo folder đích
            os.makedirs(dest_path, exist_ok=True)

            # Tải từng file trong folder
            success = True
            for file_info in folder_structure:
                relative_path = file_info["path"]
                file_size = file_info["size"]

                print(f"\nDownloading {relative_path} ({file_size} bytes)...")

                # Tại file với folder_name
                if not self._download_file(relative_path, file_size, peers, folder_name):
                    print(f"Error downloading {relative_path}")
                    success = False
                    break

            if success:
                print(f"\nDownloaded '{folder_name}'")
                self.send_request("completed", info_hash)
                return True
            return False

        except Exception as e:
            print(f"Error downloading folder: {e}")
            return False

    def _get_folder_structure(self, peer, folder_name):
        """Lấy cấu trúc folder từ peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                request = {
                    "type": "get_folder_structure",
                    "folder_name": folder_name
                }
                sock.sendall(json.dumps(request).encode())

                # Nhận response với timeout
                sock.settimeout(10)
                response_data = b""
                while True:
                    try:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        response_data += chunk
                    except socket.timeout:
                        print("Timeout receiving response")
                        break

                if not response_data:
                    print("Can't receive response")
                    return None

                try:
                    response = json.loads(response_data.decode())
                    if response.get("status") == "ok":
                        structure = response.get("structure")
                        print(f"Get folder structure: {structure}")
                        return structure
                    else:
                        print(f"Error: {response.get('message')}")
                        return None
                except json.JSONDecodeError as e:
                    print(f"Error decode JSON: {e}")
                    print(f"Response data get: {response_data}")
                    return None

        except Exception as e:
            print(f"Error: {e}")
            import traceback
            traceback.print_exc()
            return None

    def _show_download_status(self):
        """Hiển thị trạng thái của các file đang tải."""
        if not self.download_threads:
            print("No file is downloading.")
            return

        print("\nFiles downloading:")
        for file_name in self.download_threads:
            print(f"- {file_name}")


if __name__ == "__main__":
    client = Client(peer_id="peer2", port=6002, client_folder="client2")
    client.cmd_interface()
