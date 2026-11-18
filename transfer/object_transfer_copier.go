package transfer

import (
	ctx "context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/APTrust/preservation-services/constants"
	"github.com/APTrust/preservation-services/models/common"
	"github.com/APTrust/preservation-services/models/registry"
	"github.com/APTrust/preservation-services/models/service"
	"github.com/APTrust/preservation-services/network/glacier"
	"github.com/APTrust/preservation-services/restoration"
	"github.com/APTrust/preservation-services/util"
	"github.com/minio/minio-go/v7"
)

// Based on ingest_preservation_uploader and bag_restorer.
// TODO: Use the StorageRecord in models/services

// ObjectTransferCopier copies files from one bucket to another by admin request.
type ObjectTransferCopier struct {
	Base
}

// NewObjectTransferCopier returns a new ObjectTransferCopier which can
// copy all files of an object from one bucket to another.
func NewObjectTransferCopier(context *common.Context, workItemID int64, transferObject *service.TransferObject) *ObjectTransferCopier {
	return &ObjectTransferCopier{
		Base: Base{
			Context:        context,
			TransferObject: transferObject,
			WorkItemID:     workItemID,
		},
	}
}

// Run copies all of an object's files to a new specified bucket.
// It returns the number of files processed and an error, if there was one.
//
// Note that "number of files processed" should match the number of files
// in the object. That doesn't mean all of those files were copied,
// because bagit.txt, manifests and other files are never copied to
// preservation.
//
// The StorageRecords attached to each TransferFile record where and when each
// file was uploaded.
func (copier *ObjectTransferCopier) Run() (int, []*service.ProcessingError) {
	copyFn := copier.getCopyFunction()
	options := service.TransferFileApplyOptions{
		MaxErrors:   30,
		MaxRetries:  4,
		RetryMs:     1000,
		SaveChanges: true,
		WorkItemID:  copier.WorkItemID,
	}
	// TODO check on the following call
	copier.TransferObjectSave()

	// First off - are we transferring out of a Glacier option?
	// If so, we must first wait to restore all files into hot storage so we can copy them out.

	/*if isGlacierOption(service.TransferObject.SourceStorageOption) {
		completed, pending, errored, errors := copier.restoreAllFiles()
		if completed > 1 && pending == 0 && errored == 0 && len(errors) == 0 {

		}
		fileCount = completed + pending + errored
		// If we have no errors but not all files are ready in S3,
		// return a non-fatal error so the worker will requeue this
		// item and check it again in a few hours.
		if len(errors) == 0 && !copier.TransferObject.AllFilesRestored {
			err := fmt.Errorf("Initiated restore, but files are not yet available in S3. Requeued for later recheck.")
			errors = append(errors, copier.Error(copier.TransferObject.Identifier, err, false))
		}

		// !!! do NOT continue down until this is all done if transferring from glacier.
		// We may need to release these files later
	}*/

	// First things first. We need to save a temporary record of each file in this object - in Redis.
	pageNumber := 1
	for {
		files, err := GetBatchOfFiles(copier.Context, copier.TransferObject.ID, pageNumber)
		if err != nil {
			copier.Context.Logger.Errorf("Could not get batch of files for transfer of object: %s", copier.TransferObject.ID)
		}
		for _, gf := range files {
			// Get the file.
			// obj, _, err := copier.getS3Object(gf)
			// if err != nil {
			// copier.Context.Logger.Errorf("Could not get file for transfer: %s", gf.Identifier)
			// }
			// defer obj.Close()
			pathInBag, err := gf.PathInBag()
			if err != nil {
				copier.Context.Logger.Errorf("Could not get path in bag for file: %s", gf.Identifier)
			}
			transferFile := service.NewTransferFile(copier.TransferObject.ObjectIdentifier, pathInBag)
			transferFile.UUID = gf.UUID
			transferFile.Size = gf.Size
			// Save checksums for fixity check after the transfer
			// Save to Redis.
			copier.TransferFileSave(transferFile)
		}
		if len(files) == 0 {
			break
		}
		pageNumber++
	}
	// We will delete these temporary records from Redis when we're done transferring

	return copier.Context.RedisClient.TransferFilesApply(copyFn, options)
}

// This is the file copier. Run() runs it on each file in this object.
func (copier *ObjectTransferCopier) getCopyFunction() service.TransferFileApplyFn {
	// If Object is locked by another work item - do not run
	// Add double validation like with deletes.

	// Hard coding the source and target options for now.
	copier.TransferObject.TargetStorageOption = constants.StorageGlacierVA
	copier.TransferObject.SourceStorageOption = constants.StorageStandard

	targetPreservationBuckets := copier.Context.Config.PreservationBucketsFor(copier.TransferObject.TargetStorageOption)
	sourcePreservationBuckets := copier.Context.Config.PreservationBucketsFor(copier.TransferObject.SourceStorageOption)

	return func(transferFile *service.TransferFile) (errors []*service.ProcessingError) {
		for _, preservationBucket := range targetPreservationBuckets {

			// Should always try to save here - will check back
			if !transferFile.NeedsSaveAt(preservationBucket.Provider, preservationBucket.Bucket) {
				reason := "file has already been uploaded or copied over in transfer"
				if !transferFile.HasPreservableName() {
					reason = "file does not have preservable name in transfer"
				} else if !transferFile.NeedsSave {
					reason = "NeedsSave is false (during transfer)"
				}
				copier.Context.Logger.Infof("Skipping: %s because %s to %s/%s as %s",
					transferFile.Identifier(), reason, preservationBucket.Provider,
					preservationBucket.Bucket, transferFile.UUID)
				continue
			}
			var processingError *service.ProcessingError

			// User S3 server-side copying only in US East 1, where our
			// receiving buckets are. Cross-region server-side copying
			// is too slow. https://trello.com/c/52YwknCr
			// TODO: Since we could be copying from anywhere with the transfer case,
			// we may only use this when the source and target buckets are in the same region, not just east 1
			if preservationBucket.Provider == constants.StorageProviderAWS && preservationBucket.Region == constants.RegionAWSUSEast1 {
				processingError = copier.CopyToTargetPreservationServerSide(transferFile, sourcePreservationBuckets[0], preservationBucket)
			} else {
				processingError = copier.CopyToTargetPreservation(transferFile, sourcePreservationBuckets[0], preservationBucket)
			}
			if processingError != nil {
				errors = append(errors, processingError)
			} else {
				// Add a StorageRecord to this file. Set only the
				// properties that indicate we've uploaded it.
				// Additional StorageRecord properties will be set
				// later when we confirm the upload succeeded.
				storageRecord := &service.StorageRecord{
					Bucket:   preservationBucket.Bucket,
					Provider: preservationBucket.Provider,
					StoredAt: time.Now().UTC(),
					URL:      preservationBucket.URLFor(transferFile.UUID),
				}
				copier.Context.Logger.Infof("Transfer copied %s to %s/%s as %s", transferFile.Identifier(), preservationBucket.Provider, preservationBucket.Bucket, transferFile.UUID)
				transferFile.SetStorageRecord(storageRecord)
			}
		}
		return errors
	}
}

// CopyToTargetPreservationServerSide copies an object from one preservation bucket to another.
// This uses CopyObject to do a bucket-to-bucket copy if the source and target buckets are
// in the same region.
//
// Avoid calling this directly. Call Run() instead. This is
// public so we can test it.
func (copier *ObjectTransferCopier) CopyToTargetPreservationServerSide(transferFile *service.TransferFile, sourcePreservationBucket *common.PreservationBucket, targetPreservationBucket *common.PreservationBucket) *service.ProcessingError {
	client, err := copier.getS3Client(targetPreservationBucket.Provider)
	if err != nil {
		copier.Context.Logger.Error(err, transferFile.Identifier())
		return copier.Error(transferFile.Identifier(), err, false)
	}
	// Comments at https://github.com/minio/minio-go/blob/44ba45c1aa02cff384a840fe35950b50978bf620/api-compose-object.go#L48-L56
	// suggest that CopyObject will copy all of the object's user metadata
	// automatically. We'll need to test specifically to ensure that's true.
	// If not, change the last param of NewDestinationInfo to valid
	// userMeta map[string]string, which can come from ingestFile.GetPutOptions()
	sourceOpts := minio.CopySrcOptions{
		Bucket: sourcePreservationBucket.Bucket,
		Object: transferFile.UUID, // source file uses existing UUID key so we don't need copier.S3KeyFor(transferFile),
	}
	destOpts := minio.CopyDestOptions{
		Bucket: targetPreservationBucket.Bucket,
		Object: transferFile.UUID, // keep the same UUID even though we're transferring to a different bucket, it's just easier!
	}

	// CopyObject handles objects only up to 5GB.
	if transferFile.Size <= constants.MaxServerSideCopySize {
		copier.Context.Logger.Infof("Copying during transfer %s from %s to %s as %s using CopyObject()", transferFile.Identifier(), sourcePreservationBucket.Bucket, targetPreservationBucket.Bucket, transferFile.UUID)
		_, err = client.CopyObject(ctx.Background(), destOpts, sourceOpts)
	} else {
		copier.Context.Logger.Infof("Copying during transfer %s from %s to %s as %s using ComposeObject()", transferFile.Identifier(), sourcePreservationBucket.Bucket, targetPreservationBucket.Bucket, transferFile.UUID)
		// ComposeObject handles items up to 5TB in a multipart server-to-server put.
		_, err = client.ComposeObject(ctx.Background(), destOpts, sourceOpts)
	}

	if err != nil {
		copier.Context.Logger.Infof("Error copying during transfer %s (%s) to %s/%s: %v", transferFile.Identifier(), transferFile.UUID, targetPreservationBucket.Provider, targetPreservationBucket.Bucket, err)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	return nil
}

// CopyToPreservation copies an object from AWS staging to an
// external S3 provider.
//
// When copying from AWS staging to an external provider, we need two
// Minio clients: one that has credentials to connect to the source,
// and one with credentials to connect to the destination. We need to
// stream data from source, through localhost, to destination. That
// will be slow.
//
// Avoid calling this directly. Call Run() instead. This is
// public so we can test it.
func (copier *ObjectTransferCopier) CopyToTargetPreservation(transferFile *service.TransferFile, sourcePreservationBucket *common.PreservationBucket, targetPreservationBucket *common.PreservationBucket) *service.ProcessingError {
	// srcClient, err := copier.getS3Client(constants.StorageProviderAWS)
	srcClient, err := copier.getS3Client(sourcePreservationBucket.Bucket)
	if err != nil {
		copier.Context.Logger.Error(transferFile.Identifier(), err)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	// Note that, while we normally just get a general client for the S3 provider,
	// Minio gets confused about which regions buckets are in. So in this case,
	// we get a specific client for the target bucket, with the region explicitly
	// pre-set. See https://trello.com/c/1yExAPkV
	destClient, err := copier.getS3Client(targetPreservationBucket.Bucket)
	if err != nil {
		copier.Context.Logger.Error(transferFile.Identifier(), err)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	// Get the object data out of its current place in preservation.
	// Note: This will be different for Glacier and Deep Glacier.
	// We will need to kick off a Glacier Restore request and bring it into an S3 bucket
	// Can we restore it directly to the preservation bucket? - cannot do this as the copy only lasts limited time
	// We would need to restore it FIRST to S3 before we get to here.
	srcObject, err := srcClient.GetObject(
		ctx.Background(),
		sourcePreservationBucket.Bucket,
		copier.S3KeyFor(transferFile),
		minio.GetObjectOptions{},
	)
	if err != nil {
		copier.Context.Logger.Infof("Error getting transfer source object for %s (%s/%s): %v", transferFile.Identifier(), sourcePreservationBucket.Provider, sourcePreservationBucket.Bucket, err)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	defer srcObject.Close()
	putOptions, err := transferFile.GetPutOptions()
	if err != nil {
		copier.Context.Logger.Infof("Error getting transfer PutOptions for %s (%s/%s): %v", transferFile.Identifier(), sourcePreservationBucket.Provider, sourcePreservationBucket.Bucket, err)
		return copier.Error(transferFile.Identifier(), err, false)
	}

	// Work-around for Wasabi multispace header bug. https://trello.com/c/SDasvwk8
	// For Wasabi, or a case where a whitespace is included in the file path, use bagpath-encoded header. For all others, use bagpath.
	// Note that UserMetadata initially contains both.
	if util.StringListContains(constants.WasabiStorageProviders, targetPreservationBucket.Provider) {
		delete(putOptions.UserMetadata, "bagpath") // or else Wasabi rejects this
		copier.Context.Logger.Infof("For Wasabi, using header 'bagpath-encoded' with value %s", putOptions.UserMetadata["bagpath-encoded"])
	} else if strings.Contains(transferFile.PathInBag, constants.NarrowNonBreakingSpace) || strings.ContainsRune(transferFile.PathInBag, constants.LineSeparator) {
		delete(putOptions.UserMetadata, "bagpath")
		copier.Context.Logger.Infof("A whitespace character was detected, using header 'bagpath-encoded' with value %s", putOptions.UserMetadata["bagpath-encoded"])
	} else {
		delete(putOptions.UserMetadata, "bagpath-encoded") // not necessary for other cases
	}

	copier.Context.Logger.Infof("Copying via transfer %s (%s) from %s to %s using PutObject()", transferFile.Identifier(), transferFile.UUID, sourcePreservationBucket.Bucket, targetPreservationBucket.Bucket)

	// Send it!
	uploadInfo, err := destClient.PutObject(
		ctx.Background(),
		targetPreservationBucket.Bucket,
		transferFile.UUID,
		srcObject,
		transferFile.Size,
		putOptions,
	)
	if err != nil {
		copier.Context.Logger.Infof("Error copying during transfer %s (%s) to %s/%s: %v", transferFile.Identifier(), transferFile.UUID, targetPreservationBucket.Provider, targetPreservationBucket.Bucket, err)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	if uploadInfo.Size != transferFile.Size {
		err = fmt.Errorf("Copied only %d of %d bytes from source to target during transfer (UUID %s)", uploadInfo.Size, transferFile.Size, transferFile.UUID)
		return copier.Error(transferFile.Identifier(), err, false)
	}
	return nil
}

// getS3Client for this provider or bucket
func (copier *ObjectTransferCopier) getS3Client(providerOrBucket string) (*minio.Client, error) {
	client := copier.Context.S3Clients[providerOrBucket]
	if client == nil {
		return nil, fmt.Errorf("Cannot find S3 client for provider or bucket %s", providerOrBucket)
	}
	return client, nil
}

// getS3Object returns a *minio.Object and digest map for the specified
// GenericFile, so we can stream it to wherever it needs to go.
// func (copier *ObjectTransferCopier) getS3Object(gf *registry.GenericFile) (obj *minio.Object, digests map[string]string, err error) {
// digests = make(map[string]string)
// b, _, err := BestSource(copier.Context, gf)
// if err != nil {
// return nil, digests, err
// }
// copier.Context.Logger.Infof("Getting %s from %s with UUID %s", gf.Identifier, b.Bucket, gf.UUID)
// client := copier.Context.S3Clients[b.Bucket]
// obj, err = client.GetObject(ctx.Background(), b.Bucket, gf.UUID, minio.GetObjectOptions{})
// return obj, digests, err
// }

// BestSource returns the best preservation bucket from which
// to obtain a file. We generally want to source from S3 over Glacier,
// and US East over other regions. We only need to figure this out once,
// since all of an object's files will be stored in the same preservation
// bucket or buckets.
func BestSource(context *common.Context, gf *registry.GenericFile) (bestSource *common.PreservationBucket, storageRecord *registry.StorageRecord, err error) {
	priority := 10000
	for _, sr := range gf.StorageRecords {
		for _, preservationBucket := range context.Config.PreservationBuckets {
			if preservationBucket.HostsURL(sr.URL) && preservationBucket.RestorePriority < priority {
				bestSource = preservationBucket
				storageRecord = sr
				priority = preservationBucket.RestorePriority
			}
		}
	}
	if priority == 10000 {
		err = fmt.Errorf("Could not find any suitable source for %s. (%d preservation URLS, %d PreservationBuckets)", gf.Identifier, len(gf.StorageRecords), len(context.Config.PreservationBuckets))
	} else {
		context.Logger.Infof("Most accessible source for %s is %s", gf.Identifier, bestSource.Bucket)
	}
	return bestSource, storageRecord, err
}

// GetBatchOfFiles returns a batch of GenericFile records from Registry.
// This allows us to retrieve our records for every file of the existing object so we can copy them to their new destination.
// Check if StorageOption is in DB at Object or File level
func GetBatchOfFiles(context *common.Context, objectID int64, pageNumber int) (genericFiles []*registry.GenericFile, err error) {
	params := url.Values{}
	params.Set("intellectual_object_id", strconv.FormatInt(objectID, 10))
	params.Set("page", strconv.Itoa(pageNumber))
	params.Set("per_page", strconv.Itoa(100))
	params.Set("sort", "identifier")
	params.Set("state", "A")
	resp := context.RegistryClient.GenericFileList(params)
	return resp.GenericFiles(), resp.Error
}

// Restore all of the files belonging to an IntellectualObject.
func (c *ObjectTransferCopier) restoreAllFiles() (completed, pending, errored int, errors []*service.ProcessingError) {
	pageNumber := 1
	for {
		files, err := GetBatchOfFiles(c.Context, c.TransferObject.ID, pageNumber)
		if err != nil {
			errors = append(errors, c.Error(c.TransferObject.ObjectIdentifier, err, false))
			return completed, pending, errored, errors
		}
		for _, gf := range files {
			restoreStatus, errs := c.requestRestoration(gf)
			errors = errs
			switch restoreStatus {
			case RestoreCompleted:
				completed++
			case RestorePending:
				pending++
			case RestoreError:
				errored++
			}
		}
		if len(files) == 0 {
			break
		}
		pageNumber++
	}
	return completed, pending, errored, errors
}

// Glacier response statuses. Pending means the restoration has been
// requested but not completed. Completed means the item has been copied
// back to S3. Error means something went wrong.
const (
	RestorePending = iota
	RestoreCompleted
	RestoreError
)

// Send the restoration request to Glacier and return the status.
func (c *ObjectTransferCopier) requestRestoration(gf *registry.GenericFile) (restoreStatus int, errors []*service.ProcessingError) {
	_, storageRecord, err := restoration.BestRestorationSource(c.Context, gf)
	if err != nil {
		errors = append(errors, c.Error(gf.Identifier, err, true))
		return RestoreError, errors
	}
	c.Context.Logger.Infof("For object transfer: Requesting Glacier restore of file '%s' (uuid %s) from %s", gf.Identifier, gf.UUID, storageRecord.URL)
	statusCode, body, err := glacier.Restore(c.Context, storageRecord.URL)
	c.Context.Logger.Infof("Response from Glacier (%d): %s", statusCode, body)
	if err != nil {
		errors = append(errors, c.Error(gf.Identifier, err, false))
		return RestoreError, errors
	}
	if statusCode == http.StatusNotFound {
		err = fmt.Errorf("Glacier returned 404 - object not found.")
		errors = append(errors, c.Error(gf.Identifier, err, true))
		return RestoreError, errors
	} else {
		c.Context.Logger.Infof("Glacier returned StatusCode %d for %s", statusCode, gf.Identifier)
	}

	switch statusCode {
	case http.StatusOK:
		// 200 means item has already been restored to S3
		c.Context.Logger.Infof("File for transfer %s (%s) has been copied to S3", gf.Identifier, gf.UUID)
		restoreStatus = RestoreCompleted
	case http.StatusForbidden:
		// 403 means item is in S3 storage class, not Glacier.
		// We'll hit this often when testing on staging and demo,
		// where items take a day or so to transition from S3
		// to Glacier. As long as it's in S3, we're OK to proceed.
		if c.isInS3StorageClass(body) {
			c.Context.Logger.Infof("File for transfer %s (%s) is already in S3 storage class", gf.Identifier, gf.UUID)
			restoreStatus = RestoreCompleted
		} else {
			// If this is forbidden for some other reason, it's likely
			// bad credentials or a misconfigured bucket. Neither case
			// should ever happen, and both require admin intervention.
			c.Context.Logger.Errorf("File for transfer %s (%s): forbidden, but not because of storage class.", gf.Identifier, gf.UUID)
			err = fmt.Errorf("Glacier returned status %d: %s", statusCode, body)
			errors = append(errors, c.Error(gf.Identifier, err, true))
			restoreStatus = RestoreError
		}
	case http.StatusAccepted:
		// 202/Accepted means the restore request has been queued
		c.Context.Logger.Infof("Glacier Restoration request for transfer of %s (%s) has been accepted", gf.Identifier, gf.UUID)
		restoreStatus = RestorePending
	case http.StatusConflict:
		// 409/Conflict means restore request is in progress
		c.Context.Logger.Infof("Glacier Restoration request for transfer of %s (%s) was accepted earlier and is pending", gf.Identifier, gf.UUID)
		restoreStatus = RestorePending
	case http.StatusServiceUnavailable:
		c.Context.Logger.Infof("Glacier Restoration request for transfer of %s (%s) temporarily denied: expedited restore service unavailable. Try again later.", gf.Identifier, gf.UUID)
		restoreStatus = RestorePending
	default:
		err = fmt.Errorf("Glacier returned unexpected status %d: %s", statusCode, body)
		errors = append(errors, c.Error(gf.Identifier, err, true))
		restoreStatus = RestoreError
	}
	return restoreStatus, errors
}

func (c *ObjectTransferCopier) isInS3StorageClass(body string) bool {
	// Body is typically ~200 bytes of XML
	return strings.Contains(body, "InvalidObjectState")
}
