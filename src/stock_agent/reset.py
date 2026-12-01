"""
stock-reset — wipe Kafka topics so you can run the demo again cleanly.

Usage:
    uv run stock-reset
"""
from confluent_kafka.admin import AdminClient, NewTopic

from stock_agent.config import (
    TOPIC_STOCK_STATE,
    TOPIC_STOCK_TICKS,
    TOPIC_TRADE_SIGNALS,
    kafka_config,
)
from rich.console import Console

console = Console()

TOPICS_TO_RESET = [TOPIC_STOCK_TICKS, TOPIC_STOCK_STATE, TOPIC_TRADE_SIGNALS]


def main():
    console.print("[yellow]⚠️  This will delete and recreate the stock topics.[/yellow]")
    confirm = input("Continue? (y/n): ").strip().lower()
    if confirm != "y":
        console.print("Aborted.")
        return

    admin = AdminClient(kafka_config())

    # Delete
    fs = admin.delete_topics(TOPICS_TO_RESET, operation_timeout=30)
    for topic, f in fs.items():
        try:
            f.result()
            console.print(f"[red]Deleted:[/red] {topic}")
        except Exception as e:
            console.print(f"[dim]Delete skipped ({topic}): {e}[/dim]")

    # Recreate stock_ticks (the others are created by Flink CTAS)
    new_topics = [NewTopic(TOPIC_STOCK_TICKS, num_partitions=1, replication_factor=3)]
    fs = admin.create_topics(new_topics)
    for topic, f in fs.items():
        try:
            f.result()
            console.print(f"[green]Created:[/green] {topic}")
        except Exception as e:
            console.print(f"[red]Create failed ({topic}): {e}[/red]")

    console.print("\n[bold green]Reset complete.[/bold green]")
    console.print("Re-run the Flink SQL statements from scratch before starting stock-feed.")


if __name__ == "__main__":
    main()
