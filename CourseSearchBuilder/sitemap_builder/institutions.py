from CourseSearchBuilder.sitemap_builder.base import SitemapBuilder


class InstitutionsSitemapBuilder(SitemapBuilder):
    def build_url(self, item_params: dict[str, str], language: str) -> str:
        """Builds the URL for a single institution ID in a given language"""
        institution_id = item_params["institution_id"]
        return f"{self.base_url}/{language}/institution-details/{institution_id}/"
