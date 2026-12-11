from setuptools import setup
import os

def get_version_from_file():
    version = "0.0.0"
    version_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "VERSION")
    with open(version_file, "r", encoding="utf-8") as f:
        version = f.readline().strip()
    
    return version


setup(
    name='uvparam',
    version=get_version_from_file(),
    description='Sichern und Wiederherstellen von UV4 Parametern',
    author='Sönke Weis',
    author_email='sw@strunck-weis.de',
    url='http://www.ulovisor.de',
    py_modules=['uvparam'],
    install_requires=[
        "Click","asyncio", "asyncua"
    ],
    entry_points={
        'console_scripts': [
            'uvparam = uvparam:cli',
        ],
    },
)