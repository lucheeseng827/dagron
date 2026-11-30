"""An HTTPS server on loopback, for dagron-step-fetch's `ca_cert` tests.

Serves the files under ROOT over TLS with CERT and KEY. Prints the port it
listens on, then serves. The standard library only.

    httpsd.py ROOT CERT KEY
"""

import functools
import http.server
import ssl
import sys


def main() -> None:
    root, cert, key = sys.argv[1:4]
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=root)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    print(server.server_address[1], flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
