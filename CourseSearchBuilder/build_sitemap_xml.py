import io
import os

from CourseSearchBuilder.get_collections import (
    get_collections,
    get_institutions,
)
from CourseSearchBuilder.sitemap_builder import (
    create_builder_for_type,
    SitemapXMLType,
)
from SharedCode.blob_helper import BlobHelper

BASE_URL = os.environ["BASE_URL"]


def build_sitemap_xmls() -> None:
    blob_helper = BlobHelper()
    sitemap_storage_container_name = os.environ["AzureStorageJSONFilesContainerName"]

    institutions_sitemap_blob_name = os.environ["AzureStorageInstitutionsSitemapsBlobName"]
    institution_list = get_institutions()
    institution_sitemap_xml_string = build_institutions_sitemap_xml(institution_list)
    upload_string_to_blob(
        blob_helper=blob_helper,
        storage_container_name=sitemap_storage_container_name,
        storage_blob_name=institutions_sitemap_blob_name,
        content=institution_sitemap_xml_string,
    )

    courses_sitemap_blob_name = "courses.xml"
    courses_list = get_collections("AzureCosmosDbCoursesCollectionId")
    courses_sitemap_xml_string = build_courses_sitemap_xml(courses_list)
    upload_string_to_blob(
        blob_helper=blob_helper,
        storage_container_name=sitemap_storage_container_name,
        storage_blob_name=courses_sitemap_blob_name,
        content=courses_sitemap_xml_string,
    )


def build_institutions_sitemap_xml(institution_list: list[dict[str, str]]) -> str:
    institution_params = get_institution_params(institution_list)

    institution_sitemap_builder = create_builder_for_type(
        sitemap_type=SitemapXMLType.INSTITUTIONS,
        base_url=BASE_URL,
        params=institution_params,
    )
    institution_sitemap_xml_string = institution_sitemap_builder.build_sitemap_xml()
    return institution_sitemap_xml_string


def get_institution_params(institution_list: list[dict[str, str]]) -> list[dict[str, str]]:
    institution_params = []
    for institution in institution_list:
        pub_ukprn = institution.get("institution", {}).get("pub_ukprn")
        if pub_ukprn:
            institution_params.append(
                {
                    "institution_id": pub_ukprn,
                },
            )
    return institution_params


def upload_string_to_blob(
        blob_helper: BlobHelper,
        storage_container_name: str,
        storage_blob_name: str,
        content: str,
) -> None:
    content_file = io.StringIO(content)
    encoded_file = content_file.read().encode("utf-8")
    blob_helper.write_stream_file(
        storage_container_name=storage_container_name,
        storage_blob_name=storage_blob_name,
        encoded_file=encoded_file,
    )


def build_courses_sitemap_xml(courses_list: list[dict[str, str]]) -> str:
    course_params = get_course_params(courses_list)

    courses_sitemap_builder = create_builder_for_type(
        sitemap_type=SitemapXMLType.COURSES,
        base_url=BASE_URL,
        params=course_params,
    )
    courses_sitemap_string = courses_sitemap_builder.build_sitemap_xml()
    return courses_sitemap_string


def get_course_params(course_list: list[dict[str, str]]) -> list[dict[str, str]]:
    course_params = []
    for course in course_list:
        institution_id = course.get("institution_id")
        course_id = course.get("course", {}).get("kis_course_id")
        kis_mode = course.get("course", {}).get("mode", {}).get("label")
        course_params.append(
            {
                "institution_id": institution_id,
                "course_id": course_id,
                "kis_mode": kis_mode,
            },
        )
    return course_params
