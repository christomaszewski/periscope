from setuptools import setup, find_packages
from pathlib import Path

setup(
    name="periscope",
    version="1.0.0",
    description="PERISCOPE — ROS2 graph visualization and topic inspection dashboard",
    packages=find_packages(),
    data_files=[
        ("share/periscope/static", [
            str(p) for p in Path("static").glob("*") if p.is_file()
        ]),
        ("share/ament_index/resource_index/packages", ["resource/periscope"]),
        ("share/periscope", ["package.xml"]),
    ],
    install_requires=["websockets>=12.0"],
    entry_points={"console_scripts": ["scope = periscope.node:main"]},
    zip_safe=True,
)
