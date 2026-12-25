#!/usr/bin/env python3
"""Build the same sources with isolated outputs, avoiding concurrent IDE class generation."""
from pathlib import Path
import subprocess
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "verification-output/visualizer"
OUTPUT.mkdir(parents=True, exist_ok=True)
namespace = "http://maven.apache.org/POM/4.0.0"
ET.register_namespace("", namespace)
tree = ET.parse(ROOT / "server/pom.xml")
project = tree.getroot()
build = project.find("{%s}build" % namespace)


def setting(name, value):
    node = build.find("{%s}%s" % (namespace, name))
    if node is None:
        node = ET.SubElement(build, "{%s}%s" % (namespace, name))
    node.text = str(value)


setting("sourceDirectory", ROOT / "server/src/main/java")
setting("directory", OUTPUT / "maven-build")
setting("outputDirectory", OUTPUT / "server-classes")
pom = OUTPUT / "build-pom.xml"
tree.write(pom, encoding="utf-8", xml_declaration=True)
subprocess.run(["mvn", "-q", "-f", str(pom), "compile"], check=True, timeout=120)
subprocess.run(["make", "-B", "-C", str(ROOT / "client")], check=True, timeout=120)
(OUTPUT / "classes").mkdir(exist_ok=True)
subprocess.run(["javac", "-cp", str(OUTPUT / "server-classes"), "-d", str(OUTPUT / "classes"),
                str(ROOT / "tests/visualizer/TraceHarness.java")], check=True, timeout=30)
print("PASS Linux Maven/C++/harness build; Java outputs isolated from Cursor", flush=True)
