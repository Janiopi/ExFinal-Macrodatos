#!/usr/bin/env python3
"""Renderiza la pantalla capturada de htop desde una sesión SSH con PTY."""
import argparse
from pathlib import Path

import pyte
from PIL import Image, ImageDraw, ImageFont

parser = argparse.ArgumentParser()
parser.add_argument("captura", type=Path)
parser.add_argument("png", type=Path)
parser.add_argument("encabezado")
args = parser.parse_args()

screen = pyte.Screen(112, 24)
stream = pyte.ByteStream(screen)
stream.feed(args.captura.read_bytes())
color = dict(default="#d5ddeb", black="#121827", red="#ff8a81", green="#80ecb0", brown="#f6d681",
             yellow="#ffe2a4", blue="#7dafef", magenta="#c8a9ff", cyan="#7cdcff", white="#f1f5ff",
             brightblack="#a5aabd", brightred="#ffaba4", brightgreen="#98ffbb", brightcyan="#9beaff",
             brightmagenta="#e2c6ff", brightwhite="#ffffff", brightblue="#a4c8ff", brightyellow="#fff0bc")
font = ImageFont.truetype("DejaVuSansMono.ttf", 14)
image = Image.new("RGB", (1040, 486), "#121827")
draw = ImageDraw.Draw(image)
draw.text((16, 10), args.encabezado, font=font, fill="#ffffff")
draw.line((16, 32, 1024, 32), fill="#52607a")
for row in range(screen.lines):
    for col in range(screen.columns):
        char = screen.buffer[row][col]
        x, y = 16 + col * 9, 39 + row * 18
        fg, bg = (char.bg, char.fg) if char.reverse else (char.fg, char.bg)
        if bg != "default":
            draw.rectangle((x, y, x + 8, y + 17), fill=color.get(bg, "#121827"))
        draw.text((x, y), char.data, font=font, fill=color.get(fg, "#d5ddeb"))
image.save(args.png)
