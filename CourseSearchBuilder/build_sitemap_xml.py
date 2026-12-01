import io
import logging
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


def build_sitemap_xmls() -> None:
    blob_helper = BlobHelper()
    discoveruni_base_url = os.environ["BASE_URL"]
    course_sitemap_chunk_size = int(os.environ["COURSE_SITEMAP_CHUNK_SIZE"])
    sitemap_storage_container_name = os.environ["AzureStorageSitemapsContainerName"]

    institutions_sitemap_blob_name = os.environ["AzureStorageInstitutionsSitemapsBlobName"]
    institution_list = get_institutions()
    logging.info("Building institutions sitemap...")
    institution_sitemap_xml_string = build_institutions_sitemap_xml(
        institution_list=institution_list,
        base_url=discoveruni_base_url,
    )
    logging.info("Uploading institutions sitemap...")
    upload_string_to_blob(
        blob_helper=blob_helper,
        storage_container_name=sitemap_storage_container_name,
        storage_blob_name=institutions_sitemap_blob_name,
        content=institution_sitemap_xml_string,
    )
    logging.info(f"Uploaded institutions sitemap to {sitemap_storage_container_name}/{institutions_sitemap_blob_name}")

    courses_sitemap_blob_name = os.environ["AzureStorageCoursesSitemapsBlobName"]
    courses_list = get_collections("AzureCosmosDbCoursesCollectionId")
    courses_chunks: list[list[dict[str, str]]] = chunk_list(courses_list, course_sitemap_chunk_size)

    logging.info("Building course sitemap index...")
    courses_sitemap_index_xml = build_courses_sitemap_index_xml_string(
        number_of_indices=len(courses_chunks),
        base_url=discoveruni_base_url,
    )
    logging.info("Uploading course sitemap index...")
    upload_string_to_blob(
        blob_helper=blob_helper,
        storage_container_name=sitemap_storage_container_name,
        storage_blob_name=courses_sitemap_blob_name,
        content=courses_sitemap_index_xml,
    )
    logging.info(f"Uploaded course sitemap index to {sitemap_storage_container_name}/{courses_sitemap_blob_name}")

    for index, chunk in enumerate(courses_chunks):
        logging.info(f"Building course sitemap {index}")
        courses_sitemap_xml_string = build_courses_sitemap_xml(
            courses_list=chunk,
            base_url=discoveruni_base_url,
        )
        chunk_file_name = courses_sitemap_blob_name.replace(".xml", f"_{index}.xml")
        logging.info(f"Uploading course sitemap {index}")
        upload_string_to_blob(
            blob_helper=blob_helper,
            storage_container_name=sitemap_storage_container_name,
            storage_blob_name=chunk_file_name,
            content=courses_sitemap_xml_string,
        )
        logging.info(f"Uploaded course sitemap to {sitemap_storage_container_name}/{chunk_file_name}")


def build_institutions_sitemap_xml(institution_list: list[dict[str, str]], base_url: str) -> str:
    institution_params = get_institution_params(institution_list)

    institution_sitemap_builder = create_builder_for_type(
        sitemap_type=SitemapXMLType.INSTITUTIONS,
        base_url=base_url,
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


def build_courses_sitemap_index_xml_string(number_of_indices: int, base_url: str) -> str:
    xml_string = (
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        '{}'
        '</sitemapindex>'
    )
    ids_list = range(1, number_of_indices + 1)
    sitemaps = [
        f"<sitemap><loc>{base_url}/sitemaps/courses_{id}.xml</loc></sitemap>\n" for id in ids_list
    ]
    return xml_string.format("".join(sitemaps))


def build_courses_sitemap_xml(courses_list: list[dict[str, str]], base_url: str) -> str:
    course_params = get_course_params(courses_list)

    courses_sitemap_builder = create_builder_for_type(
        sitemap_type=SitemapXMLType.COURSES,
        base_url=base_url,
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


def chunk_list(items: list, chunk_size: int) -> list:
    """Split a list into a list of lists, each with up to chunk_size items."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least 1")
    return [items[i:i + chunk_size] for i in range(0, len(items), chunk_size)]
