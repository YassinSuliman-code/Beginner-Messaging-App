import asyncio
import json

HOST = "127.0.0.1"
PORT = 8765

# Choose an unused username.
USERNAME = "TcpTester1412"
PASSWORD = "TestPassword123"


async def main():
    reader, writer = await asyncio.open_connection(HOST, PORT)

    async def send(payload):
        writer.write(
            (json.dumps(payload) + "\n").encode("utf-8")
        )
        await writer.drain()

    async def receive(expected_type):
        while True:
            line = await asyncio.wait_for(
                reader.readline(), timeout=15
            )

            if not line:
                raise ConnectionError("Server disconnected")

            response = json.loads(line.decode("utf-8"))
            print("SERVER:", response)

            if response.get("type") == expected_type:
                return response

            if response.get("type") in (
                "error", "login_error", "register_error"
            ):
                raise RuntimeError(response)

    try:
        # Register
        await send({
            "type": "register",
            "username": USERNAME,
            "password": PASSWORD
        })

        await receive("register_ok")

        # Log in
        await send({
            "type": "login",
            "username": USERNAME,
            "password": PASSWORD,
            "last_seen_seq": 0
        })

        await receive("login_ok")
        await receive("sync_complete")

        print("\nTCP registration and login successful!")

    finally:
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
