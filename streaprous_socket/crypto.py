"""
streaprous_socket.crypto
~~~~~~~~~~~~~~~~~~~~~~~~

The security layer of CCP, built like the course's "t-tls" (Kurose & Ross, chapter 8).

Handshake, one round trip:
    client -> HELLO      Rc || K+(MS)       MS = 32 random bytes (the master secret),
                                            encrypted with the server's RSA public key
    server -> HELLO_ACK  Rs || HMAC(Ms, "server finished" || Rc || Rs)
The client already has the server's public key (cert/server_public.pem), so only
the real server can read MS, and only it can produce the HMAC in HELLO_ACK: a
man in the middle is detected. Rc and Rs are nonces: a replayed HELLO gives a new
Rs and therefore new keys.

Key derivation: four keys, each HMAC-SHA256(MS, label || Rc || Rs)
    Kc, Mc  encryption and MAC key for client -> server
    Ks, Ms  encryption and MAC key for server -> client

Every later packet ("record"):
    header || IV(16) || AES-256-CBC(K, IV, payload) || HMAC-SHA256(M, header || IV || ciphertext)
The MAC covers the header, so the type and the sequence number cannot be changed,
and the receiver's sequence-number window drops replayed packets.
"""
import hmac
import os
import secrets
from dataclasses import dataclass

from cryptography.hazmat.primitives import hashes, padding, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.asymmetric.padding import MGF1, OAEP
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from .wire import NONCE_SIZE, Header, pack_header

MASTER_SECRET_SIZE = 32
RSA_BITS = 2048
IV_SIZE = 16
MAC_SIZE = 32
HELLO_SIZE = NONCE_SIZE + RSA_BITS // 8          # Rc || K+(MS)
HELLO_ACK_SIZE = NONCE_SIZE + MAC_SIZE           # Rs || finished tag
_OAEP = OAEP(mgf=MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None)


class CryptoError(Exception):
    """A packet whose MAC does not verify: forged, corrupted or not for this session."""


# ---- server key pair (files in cert/) ----

def create_server_key(private_path, public_path):
    """Generate the server's RSA key pair and write both PEM files."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=RSA_BITS)
    with open(private_path, "wb") as f:
        os.chmod(private_path, 0o600)
        f.write(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                  serialization.NoEncryption()))
    with open(public_path, "wb") as f:
        f.write(key.public_key().public_bytes(serialization.Encoding.PEM,
                                              serialization.PublicFormat.SubjectPublicKeyInfo))


def load_private_key(path):
    with open(path, "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)


def load_public_key(path):
    with open(path, "rb") as f:
        return serialization.load_pem_public_key(f.read())


# ---- handshake ----

def new_master_secret(public_key):
    """Client side: a fresh master secret and its RSA encryption K+(MS)."""
    master = secrets.token_bytes(MASTER_SECRET_SIZE)
    return master, public_key.encrypt(master, _OAEP)


def open_master_secret(private_key, encrypted):
    """Server side: K-(K+(MS)) = MS. Raises ValueError for anything not made with our key."""
    return private_key.decrypt(encrypted, _OAEP)


@dataclass(frozen=True)
class SessionKeys:
    send_key: bytes
    send_mac: bytes
    recv_key: bytes
    recv_mac: bytes
    server_mac: bytes    # Ms, for the "server finished" tag


def derive_keys(master, rc, rs, is_server):
    """The key derivation function: four keys from MS and both nonces."""
    kc, ks, mc, ms = (hmac.digest(master, label + rc + rs, "sha256")
                      for label in (b"Kc", b"Ks", b"Mc", b"Ms"))
    if is_server:
        return SessionKeys(ks, ms, kc, mc, ms)
    return SessionKeys(kc, mc, ks, ms, ms)


def finished_tag(keys, rc, rs):
    return hmac.digest(keys.server_mac, b"server finished" + rc + rs, "sha256")


# ---- records ----

def seal(keys, ptype, flags, connection_id, seq, payload):
    """A complete encrypted datagram: header || IV || ciphertext || MAC."""
    padder = padding.PKCS7(128).padder()
    padded = padder.update(payload) + padder.finalize()
    iv = secrets.token_bytes(IV_SIZE)
    encryptor = Cipher(algorithms.AES(keys.send_key), modes.CBC(iv)).encryptor()
    ciphertext = encryptor.update(padded) + encryptor.finalize()
    header = pack_header(ptype, flags, connection_id, seq, IV_SIZE + len(ciphertext) + MAC_SIZE)
    record = header + iv + ciphertext
    return record + hmac.digest(keys.send_mac, record, "sha256")


def unseal(keys, header: Header, body):
    """Check the MAC, then decrypt. CryptoError if the MAC is wrong."""
    record, mac = header.raw + body[:-MAC_SIZE], body[-MAC_SIZE:]
    if not hmac.compare_digest(mac, hmac.digest(keys.recv_mac, record, "sha256")):
        raise CryptoError("bad MAC")
    iv, ciphertext = body[:IV_SIZE], body[IV_SIZE:-MAC_SIZE]
    decryptor = Cipher(algorithms.AES(keys.recv_key), modes.CBC(iv)).decryptor()
    unpadder = padding.PKCS7(128).unpadder()
    padded = decryptor.update(ciphertext) + decryptor.finalize()
    return unpadder.update(padded) + unpadder.finalize()
