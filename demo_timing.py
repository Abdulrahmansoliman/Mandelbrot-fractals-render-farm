import time


class DemoTiming:
    def __init__(self, speed_factor=1):
        if type(speed_factor) is not int or speed_factor not in (1, 3, 6):
            raise ValueError("Speed factor must be 1, 3 or 6")
        self.speed_factor = speed_factor
        self.message_delay = 0.25 * (speed_factor - 1)
        self.assignment_pause = 2 * (speed_factor - 1)

    def scale(self, seconds):
        return seconds * self.speed_factor

    def delay_message(self, events, **fields):
        if self.message_delay:
            events.record("demo.message_delay", f"Demo pacing: waiting {self.message_delay:g}s before sending this message.",
                          level="DEBUG", delay_seconds=self.message_delay, speed_factor=self.speed_factor, **fields)
            time.sleep(self.message_delay)
