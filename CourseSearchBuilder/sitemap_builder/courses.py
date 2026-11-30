from CourseSearchBuilder.sitemap_builder.base import SitemapBuilder


class CoursesSitemapBuilder(SitemapBuilder):
    def build_url(self, item_params: dict[str, str], language: str) -> str:
        """Builds the URL for a single institution ID in a given language"""
        institution_id = item_params["institution_id"]
        course_id = item_params["course_id"]
        kis_mode = item_params["kis_mode"]
        return f"{self.base_url}/{language}/course-details/{institution_id}/{course_id}/{kis_mode}/"
