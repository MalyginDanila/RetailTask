import sys
import os

# Make scripts/ importable without installing as a package
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
