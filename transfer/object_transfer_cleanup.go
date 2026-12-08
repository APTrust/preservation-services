package transfer

import (
	ctx "context"
	"fmt"
	"strings"

	"github.com/APTrust/preservation-services/models/common"
	"github.com/APTrust/preservation-services/models/service"
	"github.com/minio/minio-go/v7"
)

// Based on ingest_cleanup

// Cleanup cleans up all temporary files and data after ingest. This
// includes S3 files in the staging bucket and processing records in
// Redis.
type ObjectTransferCleanup struct {
	Base
}

// NewCleanup creates a new Cleanup. This will panic
// if the prerequisites for running the format identifier script are
// not present.
func NewObjectTransferCleanup(context *common.Context, workItemID int64, transferObject *service.TransferObject) *ObjectTransferCleanup {
	return &ObjectTransferCleanup{
		Base: Base{
			Context:        context,
			TransferObject: transferObject,
			WorkItemID:     workItemID,
		},
	}
}

func (c *ObjectTransferCleanup) Run() (fileCount int, errors []*service.ProcessingError) {
	//ready := false
	//if ready {
	// fileCount, errors = c.deleteFilesFromSourceIfReady()
	// Save IntellectualObject metadata - StorageOption is now TargetStorageOption
	//}
	if len(errors) == 0 {
		c.Context.Logger.Infof("Deleting WorkItem %d from Redis", c.WorkItemID)
		_, err := c.Context.RedisClient.WorkItemDelete(c.WorkItemID)
		if err != nil {
			errors = append(errors, c.Error(c.TransferObject.Identifier(), err, false))
		}
	}
	if len(errors) == 0 {
		// Check each file for WasTransferredSuccessfully
	}
	entireObjectTransferredSuccessfully := false
	if entireObjectTransferredSuccessfully {
		deletedFilesCount, err := c.deleteFilesFromSourceIfReady()

		if err != nil {
			// errors = append(errors, c.Error(c.TransferObject.Identifier(), err, false))
		}

		if deletedFilesCount != fileCount {
			// Report error
		} else {
			// Update PREMIS replication and deletion
			// Update Storage Records and Storage URL
			// Update object class in Registry DB on object
			// Update Historical Stats for correct billing in the next month - updating each GenericFile
		}
	} else {
		c.rollBackFailedTransfer()
	}
	return fileCount, errors
}

// !!! ONLY call this when you are SURE the entire transfer completed successfully!
func (c *ObjectTransferCleanup) deleteFilesFromSourceIfReady() (fileCount int, errors []*service.ProcessingError) {
	doneCh := make(chan struct{})
	defer close(doneCh)
	err := error(nil)
	c.Context.Logger.Infof("WorkItem %d: Cleaning up successful transfer", c.WorkItemID)

	// !!! Important! Because we know at this point that the entire object with all of its files has
	// been successfully transferred, we can now DELETE the copies stored in the SOURCE buckets.
	// For example, if we are transferring an item from High Assurance class to Glacier Virginia,
	// that means the preservation copies from High Assurance can be deleted. The fresh copies just
	// transferred for Glacier Virginia will stay and remain as the preservation record unless they are
	// changed again.
	sourcePreservationBuckets := c.Context.Config.PreservationBucketsFor(c.TransferObject.SourceStorageOption)
	for _, sourceBucket := range sourcePreservationBuckets {
		err = c.deleteFromPreservationStorage(sourceBucket, "") // key of file to delete
		if err != nil {
			// errors = append(errors, m.Error(gf.Identifier, err, false))
			continue
		}
	}

	// SET STORAGE RECORDS

	return fileCount, errors
}

// !!! The transfer partially failed. Roll back entire object transfer.
func (c *ObjectTransferCleanup) rollBackFailedTransfer() (fileCount int, errors []*service.ProcessingError) {
	doneCh := make(chan struct{})
	defer close(doneCh)
	err := error(nil)
	c.Context.Logger.Infof("WorkItem %d: Cleaning up failed transfer")

	// !!! Important! Because we know at this point that the transfer has failed,
	// we can now remove the new copies we made for this transfer. The original preservation
	// copies will reamin untouched, so from a storage perspective nothing has changed.
	// We will still save a PREMIS and work item record that this transfer was attempted, but failed.
	targetPreservationBuckets := c.Context.Config.PreservationBucketsFor(c.TransferObject.TargetStorageOption)
	for _, targetBucket := range targetPreservationBuckets {
		err = c.deleteFromPreservationStorage(targetBucket, "") // key of file to delete
		if err != nil {
			// errors = append(errors, m.Error(gf.Identifier, err, false))
			continue
		}
	}

	// SET STORAGE RECORDS

	return fileCount, errors
}

// deleteFromPreservationStroage deletes the copy of the file located
// in this S3/Glacier bucket. Note that a file may be saved in multiple
// buckets. This deletes from just one of those buckets.
func (c *ObjectTransferCleanup) deleteFromPreservationStorage(bucket *common.PreservationBucket, key string) error {
	client := c.Context.S3Clients[bucket.Bucket]
	if client == nil {
		return fmt.Errorf("No S3 client for provider %s", bucket.Provider)
	}
	err := client.RemoveObject(ctx.Background(), bucket.Bucket, key, minio.RemoveObjectOptions{})

	// We can ignore this message because the item may have been deleted
	// on a prior attempt.
	if err != nil {
		if strings.Contains(err.Error(), "key does not exist") {
			c.Context.Logger.Warningf("Item %s %s/%s does not exist. May have been deleted in prior run.", bucket.Provider, bucket.Bucket, key)
			return nil
		}
		if err.Error() == "Access Denied" && strings.Contains(bucket.Host, "wasabi") {
			err = fmt.Errorf("%v - Note that Wasabi has a minimum storage period of 30 days. Deletions before then will be denied.", err)
		}

		c.Context.Logger.Errorf("Attempt to delete item %s %s/%s failed. Provider returned: %v", bucket.Provider, bucket.Bucket, key, err)
	} else {
		c.Context.Logger.Infof("Delete item %s %s/%s", bucket.Provider, bucket.Bucket, key)
	}

	// Other errors are permission denied, bucket does not exist, conflict,
	// request limit. These need to be reported.
	return err
}
