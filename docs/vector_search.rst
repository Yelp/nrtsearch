Vector Search and Embeddings in Nrtsearch
==========================================

What is Vector/Embeddings?
--------------------------

Vector/embeddings are a simple data structure consisting of a list of (float) numbers with N dimensions to represent a variety of complex data such as photos, videos, textual data, etc., that cannot be stored in traditional databases or datastores in a searchable way. By utilizing this data structure, search engines that support vector search can find similar documents using KNN (K nearest neighbor) or ANN (approximate nearest neighbor) algorithms.

For example, one can search for photos using textual descriptions such as *"vegetarian pizza."* To achieve this, we need to first convert a large number of photos into vector embeddings, such as::

    [[1.0, 0.3, 2.1], [0.01, 0.02, 1.24], ...]

using an appropriate algorithm and store them in a database that supports vector search. Subsequently, users' textual queries will be transformed into vector embeddings, such as::

    [1.0, 3.2, 1.3]

The algorithm will then determine the most relevant photos by traversing through a graph and applying similarity algorithms such as cosine similarity, dot product, or others.

You can find more detailed information about vector embeddings in the following articles:

- `Google <https://cloud.google.com/blog/topics/developers-practitioners/meet-ais-multitool-vector-embeddings>`_
- `Elastic <https://www.elastic.co/what-is/vector-embedding>`_

Vector Search Applications
--------------------------

The following is a list of example applications that can benefit from vector search:

- Photo search
- Review search
- Similar businesses search
- Bot detection
- Chatbots

Vector Embeddings on Nrtsearch
------------------------------

Nrtsearch is based on the popular open-source search library, Lucene. Vector search support was added to Lucene in version 9+. It uses the Hierarchical Navigable Small Worlds (HNSW) graph to traverse vector data to find the most relevant results. It supports vector-only search as well as hybrid (vector + text search).

More information about Lucene's support of vector search can be found at:

- `Lucene Vector Search <https://www.apachecon.com/acna2022/slides/04_lucene_vector_search_sokolov.pdf>`_

In the following sections, we will go through different steps to launch and configure an Nrtsearch cluster with vector search support.

Launching Cluster with Vector Search Support
--------------------------------------------

Estimate Cluster Size
^^^^^^^^^^^^^^^^^^^^^

Before launching a cluster, you need to figure out how big the data will be.

The general guidelines to calculate the size introduced by embeddings is to use the following formula::

    Size in bytes = Total Num docs * Float Size * (Embeddings dimensions + hnsw additional storage)

For example, if your index will have around 390M docs with embeddings of 512 dimensions, the total size for this cluster will be around 817GB::

    => ~390M * 4 * (512 + 12) = ~817GB

Note that the above formula is only for vector fields. Other fields in the index will require additional space.

Configuring Cluster
^^^^^^^^^^^^^^^^^^^

To use vector search, you need to add `VECTOR` type field to your index or create a new index with vector fields.
See :doc:`field_types/vector` for more information.

Ingestion
^^^^^^^^^

You need to add the embeddings using AddDocumentRequests. The embeddings should be added as a jsonified list of floats in the `value` field. The number of floats should match the number of dimensions specified in the vector field definition.
Example request in json format::

    {
      "indexName": "vector_test",
      "fields": {
        "photo_id": {
          "value": ["1"]
        {
        "photo_embeddings": {
          "value": ["[0.188423157, 0.246743672, ...]"]
        }
      }
    }

You can also use lucene-client to load the documents with vector fields. Example csv input file:

    photo_id,photo_embeddings
    1,"[0.188423157, 0.246743672, ...]"
    2,"[0.188423157, 0.246743672, ...]"
    3,"[0.188423157, 0.246743672, ...]"

Search
------

KNN search can be configured using the following syntax::

    message KnnQuery {
      string field = 1;
      Query filter = 2;
      int32 k = 3;
      int32 num_candidates = 4;
      repeated float query_vector = 5;
      bytes query_byte_vector = 6;
      float boost = 7;
      optional float similarityThreshold = 8;
      FilterStrategy filter_strategy = 9;
      RescoreVector rescore_vector = 10;
    }

You can perform three types of searches using KNN:

1. Vector-only search
2. Hybrid (vector + additional filter (text, term match, etc.)) Search + inline filter
3. Hybrid (vector + additional filter (text, term match, etc.)) Search + top-level filter

Vector-only search
^^^^^^^^^^^^^^^^^^
Vector only searches are straightforward and they do the look up through the graph. The lookups are fast and accurate. The level of latency and accuracy will depend on the graph configs and the number of vector hits.
Example::

    {
      "indexName": "vector_test",
      "startHit": 0,
      "topHits": 10,
      "timeoutSec": 0,
      "retrieveFields": ["photo_id", "business_id", "caption"],
      "knn": [
        {
          "field": "photo_embeddings",
          "k": 3,
          "num_candidates": 1000,
          "query_vector": [0.188423157, 0.246743672, ...]
        }
      ]
    }

Vector Search + Inline Filter
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
This option attempts to use the HNSW graph for searching, while applying the provided filter to the documents. If the graph search visits too many documents (based on the filter cardinality per index segment), it will fall back to a brute force search of all documents that match the filter.
Example::

    {
      "indexName": "vector_test",
      "startHit": 0,
      "topHits": 10,
      "timeoutSec": 0,
      "retrieveFields": [
        "photo_id",
        "business_id",
        "caption"
      ],
      "knn": [
        {
          "field": "photo_embeddings",
          "k": 1,
          "num_candidates": 10,
       "filter": {
            "booleanQuery": {
              "clauses": [
              {
                  "occur": "MUST",
                  "query": {
                    "termQuery": {
                      "field": "business_id",
                      "intValue": 12581436
                    }
                  }
                }
              ]
            }
          },
          "query_vector": [
            0.188423157,
        ....
       ]
      }
     ]
    }

Vector Search + Top Level Filter
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
Here, Nrtsearch will try to find the best matching documents by traversing through the HNSW graph. At the same time it tries to find all the docs matching the top level query clause as well. Then it combines the results using an OR operator. While this approach is using the graph, it’s only recommended for specific use cases, as it won’t provide accurate results. For instance, if one is looking for the most similar photo in a particular business for the given photo, Nrtsearch will find top N photos that are very similar to the given photo across all businesses. It will try to pick the photos that belong to the given business as well. If some or none of the photos from the latter queries are found in the former one, then those photos will be still included in the final results, even though they may not be similar to the photo we are looking for.
Example::

    {
      "indexName": "vector_test",
      "startHit": 0,
      "topHits": 10,
      "timeoutSec": 0,
      "retrieveFields": [
        "photo_id",
        "business_id",
        "caption"
      ],
      "query": {
        "booleanQuery": {
          "clauses": [
            {
              "occur": "MUST",
              "query": {
                "termQuery": {
                  "field": "business_id",
                  "intValue": 12581436
                }
              }
            }
          ]
        }
      },
      "knn": [
        {
          "field": "photo_embeddings",
          "k": 100,
          "num_candidates": 1000,
          "query_vector": [
            0.188423157,
            -0.0844727457,
        ....
       ]
      }
     ]
    }

Another example where this particular use case may make sense is a scenario where one would want to find burger photos for a particular business. The vector search query can find its top burger photo across all businesses. The text search can apply a filter based on business ID and caption field of the document. If there are photos from the same business in the vector search, their score can be boosted using the boost parameter so that when combined with the regular text search results, they get higher score. In this case even if no photos are found from the vector search, the text search can at least show some photos whose caption matches the keyword "burger".

Rescoring Quantized Vector Search
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
For fields that use the ``hnsw_scalar_quantized`` vector search type, the graph search and the hit scores come from the
quantized vectors. To recover accuracy, the search can be oversampled and then rescored with the full precision vectors,
which are also kept in the index. Set ``rescore_vector.oversample`` to the oversampling factor:

1. The vector search collects ``ceil(k * oversample)`` hits, scored with the quantized vectors. This value is capped at
   10000. ``num_candidates`` is raised to this value if it is lower.
2. These hits are rescored with the full precision vectors.
3. The top ``k`` rescored hits are returned. Their scores are full precision similarity scores.

``oversample`` must be >= 1.0, or 0 (the default) to disable rescoring. A value of 1.0 rescores the top ``k`` hits without
collecting extra ones. ``similarityThreshold`` and ``boost`` are applied to the rescored score. Rescoring is only
supported for fields with the float element type. It also works on non-quantized float fields, but there it only adds
cost, because those search scores already use full precision. For nested vector fields, only the best matching child
document of each parent is rescored.
Example::

    {
      "indexName": "vector_test",
      "topHits": 10,
      "knn": [
        {
          "field": "photo_embeddings_quantized",
          "k": 10,
          "num_candidates": 100,
          "query_vector": [0.188423157, 0.246743672, ...],
          "rescore_vector": {
            "oversample": 3.0
          }
        }
      ]
    }

The ``exactVectorQuery`` computes similarity with the quantized vectors by default when the field uses a quantized
vector search type. Set ``full_precision`` to ``true`` to use the full precision vectors instead. This is useful as the
rescore query of a ``queryRescorer``, to rescore the hits of any first pass query with full precision vector similarity.

Quantized vector search only reads the full precision vectors for rescoring and merging, but on replicas they are loaded
into the OS page cache when the index files are copied. Since they are several times larger than the quantized vectors,
they can push hot index data out of memory. Replicas can drop them from the page cache, while still reading them on demand
for rescoring, with a ``pageCache`` ``EVICT`` rule. This should be used with ``mmapReadAdvice: BY_CONTEXT``, otherwise
OS readahead reads much of the evicted data back into the page cache. See :doc:`server_configuration` for details::

    mmapReadAdvice: BY_CONTEXT
    pageCache:
      rules:
        - files: ["*QuantizedVectorsFormat_*.vec"]
          action: EVICT

Optimizing Search Queries
-------------------------

The vector hits value represents the number of documents traversed during the vector search. It is the number of vector comparisons, which is the major factor in query performance. It plays the most important role in terms of search latencies and accuracy.
Any change that reduces the vector hits number, will decrease the latencies in expense of reducing accuracy.

A summary of trade-offs for each config:

* Improve Search Latency

  * Lower `num_candidates`

    * Lower vector hits
    * Lower accuracy

  * Lower indexing parameter values (`hnsw_m`, `hnsw_ef_construction`)

    * Lower vector hits
    * Lower accuracy
    * Lower indexing work
    * Requires reindexing

* Improve Indexing Throughput

  * Lower indexing parameter values (`hnsw_m`, `hnsw_ef_construction`)

    * Lower vector hits
    * Lower accuracy
    * Lower indexing work
    * Requires reindexing

* Improve Accuracy

  * Higher `num_candidates`

    * Higher vector hits
    * Higher accuracy

  * Rescore quantized vector search hits (`rescore_vector.oversample`)

    * Higher vector hits from oversampling
    * Full precision scores for returned hits
    * No reindexing needed

  * Higher indexing parameter values (`hnsw_m`, `hnsw_ef_construction`)

    * Higher vector hits
    * Higher accuracy
    * Higher indexing work
    * Requires reindexing
