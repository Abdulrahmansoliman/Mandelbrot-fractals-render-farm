import psutil


class ProcessPause:
    def __init__(self):
        self.suspended = {}

    def pause(self, processes):
        try:
            for process in processes:
                if not process.is_alive() or process.pid in self.suspended:
                    continue
                try:
                    target = psutil.Process(process.pid)
                    target.suspend()
                    self.suspended[process.pid] = target
                except psutil.NoSuchProcess:
                    continue
        except Exception:
            self.resume()
            raise

    def resume(self):
        errors = []
        for pid, process in list(self.suspended.items()):
            try:
                process.resume()
            except psutil.NoSuchProcess:
                pass
            except psutil.Error as error:
                errors.append(str(error))
                continue
            del self.suspended[pid]
        if errors:
            raise RuntimeError("Could not resume all processes: " + "; ".join(errors))

    def stop(self):
        for pid, process in list(self.suspended.items()):
            try:
                process.kill()
            except psutil.NoSuchProcess:
                pass
            del self.suspended[pid]
