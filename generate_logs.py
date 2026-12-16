from pathlib import Path
import random

random.seed(42)

folder = Path("logs")
folder.mkdir(exist_ok=True)

messages = [
    "User logged in",
    "SSH connection established",
    "Access denied",
    "Firewall blocked connection",
    "Authentication failed",
    "Service restarted",
    "Network connection closed"
]

for i in range(8):
    timestamp = 0
    size = 0

    with open(folder / f"log{i + 1}.txt", "wb") as file:
        while size < 128 * 1024 * 1024:
            timestamp += random.randint(0, 10)
            message = random.choice(messages) + " X" * 512
            line = f"{timestamp} {message}\n".encode()
            file.write(line)
            size += len(line)

    print(f"log{i + 1}.txt: {size / 1024**2:.2f} MiB")