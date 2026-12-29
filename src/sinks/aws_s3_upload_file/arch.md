# AWS S3 Upload File Sink - Architecture Documentation

## Overview

The AWS S3 Upload File sink uploads files to AWS S3 with write-only object permissions. Duplicate uploads on the same agent are skipped by the local checkpoint; the sink does not HeadObject.

## Purpose

- Upload files to AWS S3
- Support batch file operations
- Upload with PutObject / multipart using write-only credentials
- Handle large file uploads efficiently

## Architecture

### Component Structure

```
AWS S3 Upload File Sink
├── Processor          # Main processing logic
├── Uploader           # S3 upload operations
└── ETag Calculator    # Content-MD5 for PutObject / UploadPart
```

### Data Flow

```
Vector Events
    ↓
Processor
    ↓ (Create Files)
Uploader
    ↓ (Upload to S3)
AWS S3
```

## Configuration

### AwsS3UploadFileConfig

```rust
pub struct AwsS3UploadFileConfig {
    pub bucket: String,
    pub key_prefix: Option<String>,
    pub region: Option<RegionOrEndpoint>,
    pub auth: Option<AwsAuthentication>,
    // ... more fields
}
```

## File Processing

1. **Event Reception**: Receive Vector events
2. **File Creation**: Create files from events
3. **S3 Upload**: Upload files to S3 without reading existing objects
4. **Checkpoint**: Record the local upload so the same agent does not immediately re-upload
5. **Cleanup**: Clean up temporary files

## Features

### Batch Upload

- Upload multiple files in parallel
- Configurable batch size
- Efficient resource usage

### Write-only uploads

- Do not call HeadObject or GetObject
- Startup healthcheck does not call HeadBucket
- Content-MD5 is still sent with PutObject / UploadPart

### Retry Logic

- Automatic retry on failures
- Exponential backoff
- Configurable retry limits

## Dependencies

- **aws-sdk-s3**: AWS S3 SDK
- **aws-config**: AWS configuration
- **md-5**: MD5 for ETag calculation

## Error Handling

- **Upload Failures**: Retry with backoff
- **Network Errors**: Retry with exponential backoff

## Performance Considerations

- **Parallel Uploads**: Upload multiple files concurrently
- **Multipart Upload**: Support for large files
- **Connection Reuse**: Reuse S3 connections
