#!/usr/bin/env python3
"""
Replicant cluster synchronization test script
"""

import requests
import json
import time
import sys


def send_data(instance_url: str, text: str) -> bool:
    """Send text data to an instance"""
    try:
        response = requests.post(f"{instance_url}/add_data",
                                json={"text": text},
                                timeout=5)
        return response.status_code == 200
    except requests.RequestException:
        return False


def trigger_sync(instance_url: str) -> bool:
    """Trigger synchronization on an instance"""
    try:
        response = requests.get(f"{instance_url}/synchronize", timeout=10)
        return response.status_code == 200
    except requests.RequestException:
        return False


def get_data(instance_url: str) -> dict:
    """Get replicated data from an instance"""
    try:
        response = requests.get(f"{instance_url}/replicated_data", timeout=5)
        if response.status_code == 200:
            return response.json()
        return {}
    except (requests.RequestException, json.JSONDecodeError):
        return {}


def print_colored_comparison(data1: dict, data2: dict):
    """Print comparison of data from two instances"""

    print()

    # Instance 1
    rows1 = data1.get('rows', [])
    if rows1:
        data_str = ", ".join([row.get('data', 'N/A') for row in rows1])
        print(f"replica 1 data: {data_str}")
    else:
        print(f"replica 1 data: (empty - synchronized)")

    # Instance 2
    rows2 = data2.get('rows', [])
    if rows2:
        data_str = ", ".join([row.get('data', 'N/A') for row in rows2])
        print(f"replica 2 data: {data_str}")
    else:
        print(f"replica 2 data: (empty - synchronized)")

    print()


def run_basic(text: str):
    """Run basic test: send to first instance only"""
    instance1 = "http://localhost:8080"
    instance2 = "http://localhost:8081"

    # Send data to first instance only
    print(f"Sending text to instance 1: {text}")
    if not send_data(instance1, text):
        print(f"Failed to send data to Instance 1")
        sys.exit(1)

    # Trigger synchronization
    print("Triggering synchronization...")
    trigger_sync(instance2)

    # Wait for sync to complete
    time.sleep(2)

    # Get data AFTER synchronization
    data1 = get_data(instance1)
    data2 = get_data(instance2)

    # Print comparison
    print_colored_comparison(data1, data2)


def run_concurrent(text: str):
    """Run concurrent test: send to both instances simultaneously"""
    instance1 = "http://localhost:8080"
    instance2 = "http://localhost:8081"

    # Send data to both instances
    print(f"Sending text to both instances concurrently: {text}")

    success1 = send_data(instance1, text + " (from instance 1)")
    success2 = send_data(instance2, text + " (from instance 2)")

    if not success1:
        print(f"Failed to send data to Instance 1")
        sys.exit(1)
    if not success2:
        print(f"Failed to send data to Instance 2")
        sys.exit(1)

    # Trigger synchronization
    print("Triggering synchronization on both instances...")
    trigger_sync(instance1)
    trigger_sync(instance2)

    # Wait for sync to complete
    time.sleep(2)

    # Get data AFTER synchronization
    data1 = get_data(instance1)
    data2 = get_data(instance2)

    # Print comparison
    print_colored_comparison(data1, data2)


def main():
    """Main entry point"""

    if len(sys.argv) < 2:
        print(f"Error: Missing text parameter")
        print(f"Usage: {sys.argv[0]} [--concurrent] <text_to_send>")
        print(f"Examples:")
        print(f"  {sys.argv[0]} \"Hello World\"")
        print(f"  {sys.argv[0]} --concurrent \"Test concurrent replication\"")
        sys.exit(1)

    # Check for concurrent flag
    concurrent = False
    if sys.argv[1] == "--concurrent":
        concurrent = True
        if len(sys.argv) < 3:
            print(f"Error: Missing text parameter")
            print(f"Usage: {sys.argv[0]} --concurrent <text_to_send>")
            sys.exit(1)
        text = sys.argv[2]
    else:
        text = sys.argv[1]

    # Run appropriate test
    if concurrent:
        run_concurrent(text)
    else:
        run_basic(text)


if __name__ == "__main__":
    main()
