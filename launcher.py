import os
import sys
import subprocess


def main() -> None:
    base_dir = os.path.dirname(os.path.abspath(__file__))

    bot_path = os.path.join(base_dir, "bot.py")
    autoreply_path = os.path.join(base_dir, "autoreply.py")

    processes = []
    try:
        # Start bot.py
        processes.append(
            subprocess.Popen([sys.executable, bot_path])
        )

        # Start autoreply.py
        processes.append(
            subprocess.Popen([sys.executable, autoreply_path])
        )

        # Wait for both processes to finish
        for p in processes:
            p.wait()

    except KeyboardInterrupt:
        # On Ctrl+C, try to terminate both child processes gracefully
        for p in processes:
            if p.poll() is None:
                p.terminate()

    finally:
        # Ensure all child processes are stopped
        for p in processes:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    main()
