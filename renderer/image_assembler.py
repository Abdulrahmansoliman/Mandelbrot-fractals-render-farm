from io import BytesIO

from PIL import Image


class ImageAssembler:
    def __init__(self, job):
        self.width = job["width"]
        self.height = job["height"]
        self.max_iterations = job["max_iterations"]

    def pixel_to_color(self, value):
        if value is None:
            return (0, 0, 0)
        fraction = value / max(1, self.max_iterations - 1)
        return (int(255 * fraction), int(180 * fraction), int(255 * (1 - fraction)))

    def assemble(self, records):
        image = Image.new("RGB", (self.width, self.height))
        pixels = image.load()
        for record in records:
            task = record["task"]
            for local_row, row in enumerate(record["result"]):
                for local_col, value in enumerate(row):
                    image_row = task["row_start"] + local_row
                    image_col = task["col_start"] + local_col
                    pixels[image_col, image_row] = self.pixel_to_color(value)
        return image

    def to_png(self, records):
        with self.assemble(records) as image:
            with BytesIO() as output:
                image.save(output, format="PNG")
                return output.getvalue()

    def tile_to_png(self, record):
        task = record["task"].copy()
        width = task["col_end"] - task["col_start"]
        height = task["row_end"] - task["row_start"]
        task.update(row_start=0, row_end=height, col_start=0, col_end=width)
        assembler = ImageAssembler({"width": width, "height": height, "max_iterations": self.max_iterations})
        return assembler.to_png([{"task": task, "result": record["result"]}])
