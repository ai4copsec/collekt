"""Region arguments shared by the ``fetch`` and ``watch`` commands."""

from __future__ import annotations

import argparse
from pathlib import Path

from collekt.core.request import Region


def add_region_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the bbox, point-radius, and GeoJSON region options to ``parser``."""
    parser.add_argument("--bbox", nargs=4, type=float, metavar=("WEST", "EAST", "SOUTH", "NORTH"))
    parser.add_argument("--at-lat", type=float, help="Centre latitude (with --at-lon and --radius)")
    parser.add_argument("--at-lon", type=float, help="Centre longitude (with --at-lat and --radius)")
    parser.add_argument("--radius", type=float, help="Radius in km around the centre point")
    parser.add_argument("--region", type=Path, help="GeoJSON file describing the region")


def build_region(args: argparse.Namespace) -> Region:
    """Build the region from the parsed region options."""
    if args.bbox:
        return Region.from_bbox(args.bbox)
    if args.at_lat is not None and args.at_lon is not None and args.radius is not None:
        return Region.from_point_radius(args.at_lat, args.at_lon, args.radius)
    if args.region:
        return Region.from_geojson(args.region)
    raise ValueError("provide a region: --bbox W E S N, --at-lat/--at-lon/--radius, or --region <geojson>")
