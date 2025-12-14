#!/usr/bin/env python3
"""
XDELTAPUSH 精简版 - 适用于 iRedMail 等现有邮件服务器
只需要这一个文件 + Dovecot 配置即可实现推送通知

使用方法:
  1. 将此文件放到 /usr/local/bin/xdeltapush
  2. 配置 systemd 服务运行它
  3. 修改 Dovecot 配置指向它的 socket

依赖: pip3 install requests
"""

import json
import logging
import os
import sys
import time
from pathlib import Path
from queue import PriorityQueue
from socketserver import StreamRequestHandler, ThreadingUnixStreamServer
from threading import Thread
from uuid import uuid4

import requests

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# ============== 配置 ==============
VMAIL_DIR = Path("/var/vmail/vmail1")  # iRedMail 默认路径，根据实际修改
SOCKET_PATH = "/run/xdeltapush/metadata.socket"
NOTIFY_URL = "https://notifications.delta.chat/notify"
TOKEN_EXPIRE_DAYS = 90
# ==================================


class TokenStore:
    """存储和管理设备 token"""

    def __init__(self, vmail_dir: Path):
        self.vmail_dir = vmail_dir

    def _get_metadata_path(self, addr: str) -> Path:
        """获取用户的 metadata.json 路径"""
        # iRedMail 格式: /var/vmail/vmail1/domain.com/user/
        # 需要根据实际情况调整
        if "@" in addr:
            user, domain = addr.split("@", 1)
            return self.vmail_dir / domain / user / "metadata.json"
        return self.vmail_dir / addr / "metadata.json"

    def _read_metadata(self, addr: str) -> dict:
        path = self._get_metadata_path(addr)
        try:
            return json.loads(path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return {}

    def _write_metadata(self, addr: str, data: dict):
        path = self._get_metadata_path(addr)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(data))
        tmp_path.rename(path)

    def add_token(self, addr: str, token: str):
        """添加设备 token"""
        data = self._read_metadata(addr)
        tokens = data.setdefault("devicetoken", {})
        tokens[token] = int(time.time())
        self._write_metadata(addr, data)
        logging.info(f"Added token for {addr}")

    def remove_token(self, addr: str, token: str):
        """移除设备 token"""
        data = self._read_metadata(addr)
        tokens = data.get("devicetoken", {})
        if token in tokens:
            del tokens[token]
            self._write_metadata(addr, data)
            logging.info(f"Removed token for {addr}")

    def get_tokens(self, addr: str) -> list:
        """获取用户的所有有效 token"""
        data = self._read_metadata(addr)
        tokens = data.get("devicetoken", {})
        now = int(time.time())
        expire_threshold = now - (TOKEN_EXPIRE_DAYS * 24 * 3600)

        valid_tokens = [
            token for token, ts in tokens.items()
            if ts > expire_threshold and ts < now + 60
        ]
        return valid_tokens


class Notifier:
    """发送推送通知到 notifications.delta.chat"""

    def __init__(self, token_store: TokenStore):
        self.token_store = token_store
        self.queue = PriorityQueue()
        self._start_workers()

    def _start_workers(self, num_workers=4):
        for _ in range(num_workers):
            t = Thread(target=self._worker, daemon=True)
            t.start()

    def _worker(self):
        session = requests.Session()
        while True:
            _, (addr, token) = self.queue.get()
            try:
                res = session.post(NOTIFY_URL, data=token, timeout=60)
                if res.status_code == 200:
                    logging.info(f"Notification sent for {addr}")
                elif res.status_code == 410:
                    # Token 已失效，移除
                    self.token_store.remove_token(addr, token)
                else:
                    logging.warning(f"Notification failed: {res.status_code}")
            except Exception as e:
                logging.error(f"Notification error: {e}")

    def notify(self, addr: str):
        """为用户发送推送通知"""
        tokens = self.token_store.get_tokens(addr)
        now = time.time()
        for token in tokens:
            self.queue.put((now, (addr, token)))
        if tokens:
            logging.info(f"Queued {len(tokens)} notifications for {addr}")


class DovecotDictHandler:
    """处理 Dovecot dict 协议请求"""

    def __init__(self, token_store: TokenStore, notifier: Notifier):
        self.token_store = token_store
        self.notifier = notifier
        self.transactions = {}

    def handle_request(self, msg: str) -> str:
        """处理单个请求"""
        if not msg:
            return ""

        cmd = msg[0]
        parts = msg[1:].split("\t")

        if cmd == "H":  # Hello/握手
            return ""
        elif cmd == "L":  # Lookup
            return self._handle_lookup(parts)
        elif cmd == "B":  # Begin transaction
            return self._handle_begin(parts)
        elif cmd == "S":  # Set
            return self._handle_set(parts)
        elif cmd == "C":  # Commit
            return self._handle_commit(parts)
        else:
            logging.debug(f"Unknown command: {msg}")
            return ""

    def _handle_lookup(self, parts) -> str:
        """处理查询请求"""
        keyparts = parts[0].split("/", 2)
        if len(keyparts) >= 3 and keyparts[0] == "priv":
            keyname = keyparts[2]
            addr = parts[1] if len(parts) > 1 else ""
            if keyname == "devicetoken":
                tokens = self.token_store.get_tokens(addr)
                return f"O{' '.join(tokens)}\n"
        return "N\n"

    def _handle_begin(self, parts) -> str:
        """开始事务"""
        tx_id = parts[0]
        addr = parts[1] if len(parts) > 1 else ""
        self.transactions[tx_id] = {"addr": addr, "res": "O\n"}
        return ""

    def _handle_set(self, parts) -> str:
        """设置值"""
        tx_id = parts[0]
        if tx_id not in self.transactions:
            return ""

        addr = self.transactions[tx_id]["addr"]
        keyname = parts[1].split("/")
        value = parts[2] if len(parts) > 2 else ""

        if len(keyname) >= 3 and keyname[0] == "priv":
            key = keyname[2]
            if key == "devicetoken":
                # 客户端注册设备 token
                self.token_store.add_token(addr, value)
            elif key == "messagenew":
                # 新消息到达，发送推送
                self.notifier.notify(addr)
        return ""

    def _handle_commit(self, parts) -> str:
        """提交事务"""
        tx_id = parts[0]
        res = self.transactions.pop(tx_id, {}).get("res", "O\n")
        return res


def run_server():
    """运行 dict 代理服务器"""
    token_store = TokenStore(VMAIL_DIR)
    notifier = Notifier(token_store)
    handler = DovecotDictHandler(token_store, notifier)

    class RequestHandler(StreamRequestHandler):
        def handle(self):
            while True:
                line = self.rfile.readline()
                if not line:
                    break
                msg = line.strip().decode()
                res = handler.handle_request(msg)
                if res:
                    self.wfile.write(res.encode())
                    self.wfile.flush()

    # 创建 socket 目录
    socket_dir = Path(SOCKET_PATH).parent
    socket_dir.mkdir(parents=True, exist_ok=True)

    # 删除旧 socket
    try:
        os.unlink(SOCKET_PATH)
    except FileNotFoundError:
        pass

    logging.info(f"Starting XDELTAPUSH server on {SOCKET_PATH}")
    logging.info(f"VMAIL_DIR: {VMAIL_DIR}")

    with ThreadingUnixStreamServer(SOCKET_PATH, RequestHandler) as server:
        # 设置 socket 权限
        os.chmod(SOCKET_PATH, 0o666)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            logging.info("Shutting down...")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        VMAIL_DIR = Path(sys.argv[1])
    run_server()
