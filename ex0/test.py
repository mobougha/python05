from abc import ABC, abstractmethod
from typing import Any, List, Dict, Tuple, Union


class DataProcessor(ABC):
    """Abstract Base Class for data processors."""

    def __init__(self) -> None:
        """Initialize the data processor with an internal buffer and rank counter."""
        self._data: List[Tuple[int, str]] = []
        self._rank_counter: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Check if the provided data is appropriate for this processor."""
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Process and store the input data."""
        pass

    def output(self) -> Tuple[int, str]:
        """Extract and remove the oldest piece of data from the processor."""
        if not self._data:
            raise IndexError("No data available to output.")
        return self._data.pop(0)


class NumericProcessor(DataProcessor):
    """Processor for numeric data (int, float, and lists of these)."""

    def validate(self, data: Any) -> bool:
        """Validate if data is int, float, or a list of int/float."""
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            return all(isinstance(x, (int, float)) for x in data)
        return False

    def ingest(self, data: Union[int, float, List[Union[int, float]]]) -> None:
        """Ingest numeric data, converting it to strings."""
        if not self.validate(data):
            raise ValueError("Improper numeric data")

        if isinstance(data, (int, float)):
            self._data.append((self._rank_counter, str(data)))
            self._rank_counter += 1
        else:
            for item in data:
                self._data.append((self._rank_counter, str(item)))
                self._rank_counter += 1


class TextProcessor(DataProcessor):
    """Processor for text data (strings and lists of strings)."""

    def validate(self, data: Any) -> bool:
        """Validate if data is a string or a list of strings."""
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(x, str) for x in data)
        return False

    def ingest(self, data: Union[str, List[str]]) -> None:
        """Ingest text data."""
        if not self.validate(data):
            raise ValueError("Improper text data")

        if isinstance(data, str):
            self._data.append((self._rank_counter, data))
            self._rank_counter += 1
        else:
            for item in data:
                self._data.append((self._rank_counter, item))
                self._rank_counter += 1


class LogProcessor(DataProcessor):
    """Processor for log data (dicts with level and message)."""

    def validate(self, data: Any) -> bool:
        """Validate if data is a log dict or a list of log dicts."""
        def is_valid_log(d: Any) -> bool:
            return (isinstance(d, dict) and
                    "log_level" in d and "log_message" in d and
                    isinstance(d["log_level"], str) and
                    isinstance(d["log_message"], str))

        if is_valid_log(data):
            return True
        if isinstance(data, list):
            return all(is_valid_log(x) for x in data)
        return False

    def ingest(self, data: Union[Dict[str, str], List[Dict[str, str]]]) -> None:
        """Ingest log data, formatting it as 'LEVEL: MESSAGE'."""
        if not self.validate(data):
            raise ValueError("Improper log data")

        def format_log(d: Dict[str, str]) -> str:
            return f"{d['log_level']}: {d['log_message']}"

        if isinstance(data, dict):
            self._data.append((self._rank_counter, format_log(data)))
            self._rank_counter += 1
        else:
            for item in data:
                self._data.append((self._rank_counter, format_log(item)))
                self._rank_counter += 1


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    # Testing Numeric Processor
    print("\nTesting Numeric Processor...")
    num_proc = NumericProcessor()
    print(f"Trying to validate input '42': {num_proc.validate(42)}")
    print(f"Trying to validate input 'Hello': {num_proc.validate('Hello')}")

    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num_proc.ingest("foo")  # type: ignore
    except Exception as e:
        print(f"Got exception: {e}")

    print("Processing data: [1, 2, 3, 4, 5]")
    num_proc.ingest([1, 2, 3, 4, 5])
    print("Extracting 3 values...")
    for i in range(3):
        rank, val = num_proc.output()
        print(f"Numeric value {rank}: {val}")

    # Testing Text Processor
    print("\nTesting Text Processor...")
    text_proc = TextProcessor()
    print(f"Trying to validate input '42': {text_proc.validate(42)}")
    print("Processing data: ['Hello', 'Nexus', 'World']")
    text_proc.ingest(['Hello', 'Nexus', 'World'])
    print("Extracting 1 value...")
    rank, val = text_proc.output()
    print(f"Text value {rank}: {val}")

    # Testing Log Processor
    print("\nTesting Log Processor...")
    log_proc = LogProcessor()
    print(f"Trying to validate input 'Hello': {log_proc.validate('Hello')}")
    log_data = [
        {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
        {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}
    ]
    print(f"Processing data: {log_data}")
    log_proc.ingest(log_data)
    print("Extracting 2 values...")
    for i in range(2):
        rank, val = log_proc.output()
        print(f"Log entry {rank}: {val}")
