"""Electronic Program Guide (EPG) XMLTV Generator.

Generates standard XMLTV format EPG file for IPTV players.
"""

from pathlib import Path
from typing import List
import xml.etree.ElementTree as ET
from xml.dom import minidom
from src.config import get_project_root
from src.models import Channel
from src.utils.logger import logger


class EPGBuilder:
    """Builds standard XMLTV EPG file."""

    def __init__(self):
        self.output_dir = get_project_root() / "output"
        self.output_dir.mkdir(exist_ok=True)

    def build(self, channels: List[Channel]) -> Path:
        """Generate XMLTV EPG XML file."""
        root = ET.Element("tv")
        root.set("generator-info-name", "IPTV AutoBot")
        root.set("generator-info-url", "https://github.com/zahidrock/Auto-Update")

        for ch in channels:
            ch_elem = ET.SubElement(root, "channel")
            ch_id = ch.tvg_id or ch.name.lower().replace(" ", "_")
            ch_elem.set("id", ch_id)

            display_name = ET.SubElement(ch_elem, "display-name")
            display_name.text = ch.name

            if ch.logo:
                icon = ET.SubElement(ch_elem, "icon")
                icon.set("src", ch.logo)

        # Pretty print
        xml_str = ET.tostring(root, encoding="utf-8")
        parsed = minidom.parseString(xml_str)
        pretty_xml = parsed.toprettyxml(indent="  ")

        output_path = self.output_dir / "epg.xml"
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(pretty_xml)

        logger.info(f"Built EPG XML file: {output_path}")
        return output_path
