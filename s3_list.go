// ListObjects bucket listing: entry XML shared by ListObjectsV1/V2.

package main

import (
	"net/http"
	"strconv"
)

// commonPrefixXML renders a ListObjectsV1/V2 CommonPrefixes entry: the
// "directories" S3 fakes by rolling up everything under a delimiter
// (issue #64).
// listBucketEntries decodes the ListBucket query params (marker /
// start-after / continuation-token / delimiter, with list-type=2
// semantics when set) and returns one page of entries plus the
// truncated flag (issue #64).
func (s *s3srv) listBucketEntries(bucket string, r *http.Request) ([]listEntry, bool, error) {
	q := r.URL.Query()
	marker := q.Get("marker")
	if q.Get("list-type") == "2" {
		if t := q.Get("continuation-token"); t != "" {
			marker = t
		} else if sa := q.Get("start-after"); sa != "" {
			marker = "k:" + sa // start-after is strictly-after, first page only
		}
	}
	mk := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, e := strconv.Atoi(v); e == nil && n >= 0 && n < 1000 {
			mk = n
		}
	}
	objs, err := listAllOrdered(s.db, bucket, q.Get("prefix"), s.user(r))
	if err != nil {
		return nil, false, err
	}
	page, truncated := paginateAndRollup(objs, q.Get("prefix"), marker, q.Get("delimiter"), mk)
	return page, truncated, nil
}

type commonPrefixXML struct {
	Prefix string `xml:"Prefix"`
}
