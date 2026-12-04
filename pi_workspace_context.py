"""Read bounded, local work notes as untrusted background, never as authorization."""
import os
import stat


WORKSPACE = '/root/obsidian-vault/workspace'
MAX_WORKSPACE_FILES = 20
MAX_WORKSPACE_BYTES = 65536


def read_workspace(directory=WORKSPACE):
    root_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        names = sorted(name for name in os.listdir(root_fd) if name.endswith('.md'))
        if not names or len(names) > MAX_WORKSPACE_FILES:
            raise ValueError('workspace_file_count_invalid')
        documents = []
        total = 0
        for name in names:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root_fd)
            with os.fdopen(fd, 'rb') as source:
                if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                    raise ValueError('workspace_entry_not_regular')
                content = source.read(MAX_WORKSPACE_BYTES + 1)
            total += len(content)
            if total > MAX_WORKSPACE_BYTES:
                raise ValueError('workspace_size_limit_exceeded')
            documents.append({'file':name,'content':content.decode('utf-8')})
        return documents
    finally:
        os.close(root_fd)
