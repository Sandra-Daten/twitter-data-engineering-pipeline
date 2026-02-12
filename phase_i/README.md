# Phase I – Twitter API Access

## Project
Data Engineering Project – Collecting and Analysing Twitter Data

## Goal
The goal of Phase I is to obtain access to the Twitter API v2 and verify that communication with the API is correctly configured before starting data ingestion.

## Twitter API Details
- API Version: v2  
- Access Level: Essential (Free)  
- Monthly Limit: 500,000 tweets per project  

## Authentication (Task 1)
Access to the Twitter API is configured using credentials obtained from the Twitter Developer Portal:
- API Key and Secret  
- Bearer Token  
- Access Token and Secret  

A Twitter Developer account was created, followed by the creation of a Project and an associated Developer App.

Reference:
https://developer.twitter.com/en/docs/twitter-api/getting-started/about-twitter-api

## API Connectivity Verification (Task 2)

### Recent Search Endpoint
The Twitter Recent Search endpoint was tested using `curl`.

Command:
```bash
curl -X GET "https://api.twitter.com/2/tweets/search/recent?query=from:twitterdev"   -H "Authorization: Bearer <BEARER_TOKEN>"
```

Result:
- Successful authentication
- Valid JSON response returned
- `result_count` may be `0` depending on query and time window
- Occasional HTTP 429 (Too Many Requests) errors observed due to rate limiting, which confirms valid API usage

## Streaming API (Task 3)
The Twitter sample streaming endpoint was tested to verify streaming availability.

Command:
```bash
curl https://api.twitter.com/2/tweets/sample/stream   -H "Authorization: Bearer <BEARER_TOKEN>"
```

Result:
- HTTP 403 Client Forbidden
- Response indicates that the Streaming API is not available for the Essential access tier

This behavior is expected and confirms that streaming access is restricted for the selected API level.

## Conclusion
Twitter API v2 access was successfully configured and validated.
Authentication works correctly, rate limits are enforced as expected, and access limitations for streaming endpoints are clearly identified.
This phase confirms readiness to proceed with data ingestion and processing in subsequent phases.

---

## Supporting Screenshots
Screenshots illustrating key steps and results for this phase are provided in the `screenshots/` directory as part of the project documentation.

---

EOF
