from CourseSearchBuilder.sitemap_builder.base import (
    SitemapBuilder,
    SitemapXMLType,
)
from CourseSearchBuilder.sitemap_builder.courses import CoursesSitemapBuilder
from CourseSearchBuilder.sitemap_builder.institutions import InstitutionsSitemapBuilder


def create_builder_for_type(sitemap_type: SitemapXMLType, base_url: str, params: list) -> SitemapBuilder:
    """Creates a SitemapBuilder instance for the given sitemap type and base URL"""
    match sitemap_type:
        case SitemapXMLType.INSTITUTIONS:
            return InstitutionsSitemapBuilder(
                base_url=base_url,
                item_params_list=params,
            )
        case SitemapXMLType.COURSES:
            return CoursesSitemapBuilder(
                base_url=base_url,
                item_params_list=params,
            )
        case _:
            raise ValueError(f"Invalid sitemap type")
