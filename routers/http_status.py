"""HTTP status codes shared by the API routers.

Named constants keep the routers from drifting to bare numbers and let the
batches and graph routers agree on the same code for the same condition.
"""

HTTP_NOT_FOUND = 404
HTTP_CONFLICT = 409
HTTP_UNPROCESSABLE = 422
