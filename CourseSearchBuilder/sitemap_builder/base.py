from enum import (
    auto,
    Enum,
)


class SitemapXMLType(Enum):
    INSTITUTIONS = auto()
    COURSES = auto()


class SitemapBuilder:
    def __init__(
            self,
            base_url: str,
            item_params_list: list[dict[str, str]],
    ):
        self.xml_template: str = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="https://www.sitemaps.org/schemas/sitemap/0.9">\n'
            '{}\n'
            '</urlset>'
        )
        self.base_url = base_url
        self.item_params_list = item_params_list

    def build_sitemap_xml(self) -> str:
        """Builds the full XML sitemap string for all pages including XML heading and wrapper"""
        inner_xml_content = self.build_urls_xml()
        return self.xml_template.format(XML=inner_xml_content)

    def build_urls_xml(self) -> str:
        """Builds the XML string for all URLs to be placed inside the <urlset> tag"""
        urls_xml = ""
        for item_params in self.item_params_list:
            urls_xml += self.build_xml_for_one_item(item_params)
        return urls_xml

    def build_xml_for_one_item(self, item_params: dict[str, str]):
        """Builds the XML string for a single item, including the English and Welsh URLs"""
        item_url_en = self.build_url(item_params, "en")
        item_url_cy = self.build_url(item_params, "cy")
        en_url_xml = self.build_url_xml_with_hreflang_alternates(
            default_url=item_url_en,
            en_url=item_url_en,
            cy_url=item_url_cy,
        )
        cy_url_xml = self.build_url_xml_with_hreflang_alternates(
            default_url=item_url_cy,
            en_url=item_url_en,
            cy_url=item_url_cy,
        )
        return en_url_xml + cy_url_xml

    @staticmethod
    def build_url_xml_with_hreflang_alternates(
            default_url: str,
            en_url: str,
            cy_url: str,
    ) -> str:
        return (
            '<url>\n'
            f'<loc>{default_url}</loc>\n'
            f'<xhtml:link rel="alternate" hreflang="en" href="{en_url}" />\n'
            f'<xhtml:link rel="alternate" hreflang="cy" href="{cy_url}" />\n'
            f'<xhtml:link rel="alternate" hreflang="x-default" href="{default_url}" />\n'
            '</url>\n'
        )

    def build_url(self, item_params: dict[str, str], language: str) -> str:
        raise NotImplementedError
