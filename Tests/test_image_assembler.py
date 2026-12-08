from io import BytesIO

from PIL import Image

from renderer.image_assembler import ImageAssembler
from tile_generator.tile_generator import TileGenerator


def test_tile_positions_and_png():
    job = {"width": 5, "height": 3, "tile_size": 2, "max_iterations": 11}
    values = [
        [0, 5, 10, None, 5],
        [None, 10, 5, 0, 10],
        [10, 0, None, 5, 0],
    ]
    colors = {None: (0, 0, 0), 0: (0, 0, 255), 5: (127, 90, 127), 10: (255, 180, 0)}
    records = []
    for task in TileGenerator(job).generate_tiles():
        result = [row[task["col_start"]:task["col_end"]] for row in values[task["row_start"]:task["row_end"]]]
        records.append({"task": task, "status": "COMPLETED", "result": result})
    records.reverse()

    assembler = ImageAssembler(job)
    png = assembler.to_png(records)
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(BytesIO(png)) as image:
        assert image.format == "PNG"
        assert image.mode == "RGB"
        assert image.size == (5, 3)
        for row in range(3):
            for col in range(5):
                assert image.getpixel((col, row)) == colors[values[row][col]]
    print("PNG pixels are in the correct positions, including reversed tile order and smaller edge tiles!")


def test_one_iteration():
    assembler = ImageAssembler({"width": 2, "height": 2, "max_iterations": 1})
    assert assembler.pixel_to_color(None) == (0, 0, 0)
    assert assembler.pixel_to_color(0) == (0, 0, 255)
    print("One iteration works, and an escape value of zero is different from an unescaped point!")


if __name__ == "__main__":
    test_tile_positions_and_png()
    test_one_iteration()
