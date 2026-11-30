OfS Beta Serverless Data Pipelines
==================
OfS Beta Serverless Data Ingestion and ETL Pipelines using Azure Functions and the Azure Python SDK

Builds

master - [![Build Status](https://dev.azure.com/ofsbeta/discoverUni/_apis/build/status/prod/prod-data-pipelines?branchName=master)](https://dev.azure.com/ofsbeta/discoverUni/_build/latest?definitionId=13&branchName=master)
develop - [![Build Status](https://dev.azure.com/ofsbeta/discoverUni/_apis/build/status/dev/dev-data-pipelines?branchName=develop)](https://dev.azure.com/ofsbeta/discoverUni/_build/latest?definitionId=7&branchName=develop)

## Contents

- [Working with the JISC XML](Working With XML)

### Working with XML

The xml file is very large and to debug data issues, it is easier to look at it course by course. To facilitate this,
we've created a script to extract a course data that:

- Extracts a specific course based on institution ID (PUBUKPRN) and course ID (KISCOURSEID)
- Preserves the XML structure of the course node
- Adds proper XML declaration to the output file
- Comprehensive error handling and user feedback
- Command-line interface with both positional and flag arguments
- Handles large XML files efficiently

Commands:
```python course_extractor.py <input.xml> <outpu.xml> <pubukprn> <courseid>```

eg: `python course_extractor.py latest.xml 10000216-532986.xml 10000216 532986`

NB. Following thr file format for the output above if as this pattern is on the gitignore `*-*.xml`

### Installation

As the pipeline azure functions are written in Python using the Azure Python SDK and relevant python package
dependencies, install python version 3.11.*, the Azure Python SDK currently does not work the version 3.7*.

1) Install [.NET Core SDK 2.2](https://dotnet.microsoft.com/download)

* Continue
  with [Macbook setup](https://github.com/office-for-students/beta-data-pipelines/tree/feature/fix-xml-validation#macbook-setup)
* Continue
  with [Windows setup](https://github.com/office-for-students/beta-data-pipelines/tree/feature/fix-xml-validation#windows-setup)

#### Macbook setup

2) Install Python 3.11 (current latest stable version that works with Azure client)

Using [Homebrew](https://brew.sh/) to install

* Run the following

```
brew install python@3.11 
pip3.11 install -U pip setuptools
```

3) Install Azure CLient

Run the following in terminal:

```
brew install azure-cli
```

5) Install the core tools package to enable debugging

* Run the following in terminal:

```
brew tap azure/functions
brew install azure-functions-core-tools
```

### Configuration Settings

Add the following to your local.settings.json:

| Variable                                   | Default                  | Description                                                                                     |
|--------------------------------------------|--------------------------|-------------------------------------------------------------------------------------------------|
| FUNCTIONS_WORKER_RUNTIME                   | python                   | The programming language the function worker runs on                                            |
| AzureCosmosDbUri                           | {retrieve from portal}   | The cosmos db uri to access the datastore                                                       |
| AzureCosmosDbKey                           | {retrieve from portal}   | The cosmos database key in which to connect to the datastore                                    |
| AzureCosmosDbDatabaseId                    | discoveruni              | The name of the database in which resource documents are stored in                              |
| AzureCosmosDbInstitutionsCollectionId      | institutions             | The name of the collection in which institutions are uploaded to                                |
| AzureCosmosDbCoursesCollectionId           | courses                  | The name of the collection in which courses are uploaded to                                     |
| AzureCosmosDbUkRlpCollectionId             | ukrlp                    | The name of the collection in which ukrlp docs are uploaded to                                  |
| AzureCosmosDbUkRlpStaticCollectionId       | ukrlp_static             | The name of the collection in which ukrlp docs are uploaded to                                  |
| AzureCosmosDbSubjectsCollectionId          | subjects                 | The name of the collection in which subjects are uploaded to                                    |
| AzureCosmosDbDataSetCollectionId           | datasets                 | The name of the collection in which datasets are loaded                                         |
| AzureSearchAPIVersion                      | 2019-05-06               | The azure search API version for instance                                                       |
| AzureStorageAccountName                    | {retrieve from portal}   | The name of the storage account instance                                                        |
| AzureStorageAccountKey                     | {retrieve from portal}   | The key in which to connect to the storage account                                              |
| AzureStorageAccountConnectionString        | {retrieve from portal}   | The connection string to access storage account                                                 |
| AzureWebJobsStorage                        | {retrieve from portal}   | The default endpoint to access storage account                                                  |
| AzureStorageHesaContainerName              | hesa-raw-xml-ingest      | The name of the storage container in which the latest HESA xml is located                       |
| AzureStorageSubjectsContainerName          | subjects                 | The name of the storage container in which the latest subjects csv file is located              |
| AzureStoragePostcodesContainerName         | postcodes                | The name of the storage container in which the latest postcodes csv file is located             |
| AzureStorageJSONFilesContainerName         | jsonfiles                | The name of the storage container in which the json files will be generated                     |
| AzureStorageQualificationsContainerName    | qualifications           | The name of the storage container in which the latest qualification level csv file is located   |
| AzureStorageWelshUnisContainerName         | welsh-unis               | The name of the storage container in which the latest welsh university csv file is located      |
| AzureStorageInstitutionsCYJSONFileBlobName | institutions_cy.json     | The name of the storage blob for the welsh institution json file                                |
| AzureStorageInstitutionsENJSONFileBlobName | institutions_en.json     | The name of the storage blob for the english institution json file                              |
| AzureStoragePostcodesBlobName              |                          | The name of the storage blob for the postcode file                                              |
| AzureStorageQualificationsBlobName         | qualification-levels.csv | The name of the storage blob for the qualification levels file                                  |
| AzureStorageSubjectsBlobName               |                          | The name of the storage blob for the subject labels file                                        |
| AzureStorageSubjectsJSONFileBlobName       | subjects.json            | The name of the storage blob for the subject json file                                          |
| AzureStorageWelshUnisBlobName              |                          | The name of the storage blob for the welsh institutions file                                    |
| DatabaseThroughput                         | 400                      | The throughput (RU/s) for subjects collection                                                   |
| Environment                                |                          | The environment that is running the function                                                    |
| PostcodeIndexName                          | postcodes                | The name of the search index for postcodes                                                      |
| SearchURL                                  | {retrieve from portal}   | The uri to the azure search instance                                                            |
| SearchAPIKey                               | {retrieve from portal}   | The api key to access the azure search instance                                                 |
| StopEtlPipelineOnWarning                   | false                    | Boolean flag to stop function worker on a warning                                               |
| StorageUrl                                 | {retrieve from portal}   | The url to the top level storage                                                                |
| TimeInMinsToWaitBeforeCreateNewDataSet     | 120                      | You may need to reduce this time if you wish to run more frequently -e.g., to retry after a fix |
| AzureStorageInstitutionsSitemapsBlobName   | sitemaps.xml             | The file where the institution/courses sitemap.xml will be stored                               |

#### Running Service

To run function on a virtual environment, using terminal do the following:

```
cd ~/{PATH to workspace}
python3.11 -m venv .env
source .env/bin/activate
func host start
```

If you would like to run a single function, using the terminal do the following:

```
cd ~/{PATH to workspace}
python3.11 -m venv .env
source .env/bin/activate
cd {function name}
func host start
```

Use `ctrl c` to close function and `deactivate` to exit virtual environment

#### Running tests

To run the test suite, run the following commands

```
pip install pytest (if you haven't already installed dependencies using the requirements.txt file)
pytest -v
```

Set the -s flag if you would like the print statements to be output as well during debugging

```
pytest -s
```

### Contributing

See [CONTRIBUTING](CONTRIBUTING.md) for details.

### License

See [LICENSE](LICENSE.md) for details.

### Data mappings (XML to JSON)

See [COURSE](docs/COURSE.md) for mappings of course data

See [COURSE STATISTICS](docs/STATISTICS.md) for mappings for course statistics

See [DATASET](docs/DATASET.md) for dataset structure

See [INSTITUTION](docs/INSTITUTION.md) for mappings of institution data

##### Getting setting:

```
func azure functionapp fetch-app-settings <app-name>
func settings decrypt`

az functionapp config appsettings list --name <name> --resource-group <resource-group> > local.settings.json`
```

##### Deployment

Deployment should be done through the corresponding azure pipelines

`<details to follow>` in the mean time pipelines are defined in this repo in their respective `.yml` file

To manually deploy a change to the pipeline code run the following command:

`func azure functionapp publish <pre-prod/prod>-data-pipeline`

##### Generating a search index (when debugging):

Update `CourseSearchBuilder/__init__.py`

Change entry to:

`def main(req: func.HttpRequest, msgout: func.Out[str]):`

Update the `CourseSearchBuilder/function.json` to look like the following

```json
{
  "scriptFile": "__init__.py",
  "bindings": [
    {
      "name": "req",
      "type": "httpTrigger",
      "direction": "in",
      "methods": [
        "get"
      ]
    },
    {
      "name": "msgout",
      "type": "queue",
      "direction": "out",
      "queueName": "data-pipeline-search-queue",
      "connection": "AzureStorageAccountConnectionString"
    }
  ]
}

```

then run the function locally
`func start`

*NB* You'll need ensure you've setup the `local.settings.json` instructions for this are further up in this file. Use
the
correct environment setting if you're trying to build a new search index for prod or pre-prod or dev.

The index will be created usinh this method but function will time out as it has nothing to respond to when running this
way.
The index should exist in azure and be populated when this occurs other errors need to be investigated.

### Local Course Ingestion Script

The script `ingest_course.py` allows you to extract course data locally for either a single course or all courses from
an institution. This simplifies the process of debugging ingestion issues for specific courses or institutions without
needing to run the full ingestion. Instructions:

- Ensure all environment variables listed in the ingest_course() function docstring are set in a local `.env` file
- Obtain a copy of the HESA XML and place it in a directory of your choice
- Run the script: `python ingest_course.py -f <INPUT_XML> -p <INSTITUTION_PUBUKPRN> -c <COURSE_ID>`
- If you wish to ingest all courses from an institution, omit the `-c` flag
