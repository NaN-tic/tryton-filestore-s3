# This file is part of filestore-s3. The COPYRIGHT file at the top level of
# this repository contains the full copyright notices and license terms.
from fileinput import filename
import hashlib
import os
from functools import cache
from datetime import datetime
import time

import boto3
import uuid

from trytond.config import config
from trytond.filestore import FileStore
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

access_key = config.get('database', 'access_key', default='')
secret_key = config.get('database', 'secret_key', default='')
bucket = config.get('database', 'bucket')
endpoint = config.get('database', 'endpoint', default=None)

max_file_life_cache=config.getint('database', 'max_file_life_cache', default=3600)
max_file_life_count=config.getint('database', 'max_file_life_count', default=1000)
@cache
def get_aes_key():
    encryption_key = config.get('database', 'encryption_key', default=None)

    if not encryption_key:
        fernet_key = config.get('cryptography', 'fernet_key', default=None)
        if fernet_key:
            encryption_key = fernet_key
    return hashlib.sha256(encryption_key.encode('utf-8')).digest()


def decrypt( data): 
    key = get_aes_key()
    if not key:
        return data
    if not data or data[0:1] != b'\x01':
        """
        Checks if the data is either empty/None OR if the first byte is not 
        0x01 (encryption marker). If either condition is true, it means 
        the data is not encrypted, so it returns the data as-is without 
        attempting decryption.
        """

        return data
    
    nonce = data[1:13]
    encrypted = data[13:]
    aesgcm = AESGCM(key)
 
    return aesgcm.decrypt(nonce, encrypted, None)

def encrypt(data):
    key = get_aes_key()
    if not key:
        return data
    nonce = os.urandom(12)
    aesgcm = AESGCM(key)
    encrypted = aesgcm.encrypt(nonce, data, None)
    return b'\x01' + nonce + encrypted

def name(id, prefix=''):
    return '/'.join(filter(None, [prefix, id]))

# Check if file exists in local cache and return its content, otherwise return None
def check_cache(filename):
    if os.path.exists(filename):
        with open(filename, 'rb') as f:
            return f.read()
    return None

def save_cache(data, filename):
    os.makedirs(os.path.dirname(filename), exist_ok=True)
    with open(filename, 'wb') as f:
        f.write(data)
    
    print('Saved object to local cache: %s' % filename)


def list_cache_files(cache_root):
    files = []
    if not os.path.isdir(cache_root):
        return files
    for root, _, filenames in os.walk(cache_root):
        for name in filenames:
            path = os.path.join(root, name)
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                continue
            files.append((path, mtime))
    return files


def prune_cache_files(cache_files, max_files):
    if max_files <= 0 or len(cache_files) <= max_files:
        return []
    to_remove_count = len(cache_files) - max_files
    # Least used first: older mtime first
    to_remove = sorted(cache_files, key=lambda item: item[1])[:to_remove_count]
    removed = []
    for path, _ in to_remove:
        try:
            os.remove(path)
        except OSError:
            continue
        removed.append(path)
    return removed



class FileStoreS3(FileStore):
    _client = None

    def _id(self, data):
        return hashlib.md5(data).hexdigest()

    def _filename(self, id, prefix):
        path = self.path
        filename = os.path.join(path, prefix, id[0:2], id[2:4], id)
        filename = os.path.normpath(filename)
        if not filename.startswith(path):
            raise ValueError('Bad prefix')
        return filename

    def get(self, id, prefix=''):
        filename = self._filename(id, prefix)

        cacheFile = check_cache(filename)
        
        if cacheFile is not None:
            previous_mtime = os.path.getmtime(filename)
            now = time.time()
            elapsed_seconds = max(0.0, now - previous_mtime)
            os.utime(filename, None)
            atime = datetime.fromtimestamp(os.path.getatime(filename))
            mtime = datetime.fromtimestamp(os.path.getmtime(filename))
            print('Object found in local cache: %s' % filename)
            print('Last access: %s | Last modified: %s' % (
                atime.strftime('%Y-%m-%d %H:%M:%S'),
                mtime.strftime('%Y-%m-%d %H:%M:%S')))
            print('Time since previous modification: %.2f seconds'
                % elapsed_seconds)

            cache_files = list_cache_files(self.path)
            print('Cache files (%d):' % len(cache_files))
            for path, mtime_ts in sorted(cache_files, key=lambda item: item[1]):
                mtime = datetime.fromtimestamp(mtime_ts).strftime(
                    '%Y-%m-%d %H:%M:%S')
                print('- %s (mtime: %s)' % (path, mtime))

            removed_files = prune_cache_files(cache_files, max_file_life_count)
            if removed_files:
                print('Cache limit exceeded (%d). Removed %d least-used files:'
                    % (max_file_life_count, len(removed_files)))
                for path in removed_files:
                    print('- removed: %s' % path)
            
            if(elapsed_seconds > max_file_life_cache):
                print('Cache file is too old, deleting: %s' % filename)
                os.remove(filename)

            return cacheFile


        key = name(id, prefix)
        print('Getting object from S3: bucket=%s, key=%s' % (bucket, key))
        response = self.client.get_object(Bucket=bucket, Key=key)

        print('Saving object to local file: %s' % filename)
        
        data = decrypt(response['Body'].read())
        save_cache(data, filename)
        return data

    def getmany(self, ids, prefix=''):
        return [self.get(id, prefix) for id in ids]

    def size(self, id, prefix=''):
        key = name(id, prefix)
        response = self.client.head_object(Bucket=bucket, Key=key)
        return response['ContentLength']

    def sizemany(self, ids, prefix=''):
        return [self.size(id, prefix) for id in ids]

    def set(self, data, prefix=''):
        id = uuid.uuid4().hex
        key = name(id, prefix)

        print('Putting object to S3: bucket=%s, key=%s' % (bucket, key))
        storage_class = config.get('database', 'storage_class',
            default='STANDARD_IA')

        data = encrypt(data)
        self.client.put_object(Bucket=bucket, Key=key, Body=data,
            StorageClass=storage_class)
        return id

    def setmany(self, data, prefix=''):
        return [self.set(d, prefix) for d in data]

    def list(self, prefix=''):
        # This method is not part of FileStore API
        if prefix:
            prefix += '/'
        response = self.client.list_objects(Bucket=bucket, Prefix=prefix)
        for obj in response['Contents']:
            yield obj['Key']

    def delete(self, id, prefix=''):
        # This method is not part of FileStore API
        key = name(id, prefix)
        self.client.delete_object(Bucket=bucket, Key=key)

    def set_with_id(self, id, data, prefix=''):
        # This method is not part of FileStore API
        key = name(id, prefix)
        storage_class = config.get('database', 'storage_class',
            default='STANDARD_IA')

        data = encrypt(data)

        self.client.put_object(Bucket=bucket, Key=key, Body=data,
            StorageClass=storage_class)
        return id

    @property
    def client(self):
        # This method is not part of FileStore API
        if FileStoreS3._client is None:
            FileStoreS3._client = boto3.client('s3',
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                endpoint_url=endpoint,
                )
        return FileStoreS3._client

