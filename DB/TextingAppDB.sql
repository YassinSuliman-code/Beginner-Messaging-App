IF DB_ID('TextingAppDB') IS NULL
    CREATE DATABASE TextingAppDB;
GO

USE TextingAppDB;
GO

-- ---------------------------------------------------------------------
-- Users
-- user_id is a 6-character ID, it's generated in python.
-- password_hash = hex of 32 bytes (64 chars)
-- salt = hex of 16 bytes (32 chars).
-- ---------------------------------------------------------------------
IF OBJECT_ID('dbo.Users', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Users (
        user_id        CHAR(6)        NOT NULL PRIMARY KEY,
        username       NVARCHAR(20)   NOT NULL UNIQUE,
        password_hash  CHAR(64)       NOT NULL,
        salt           CHAR(32)       NOT NULL,
        created_at     DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT CK_Users_UsernameLength CHECK (LEN(username) >= 3)
    );
END
GO

-- ---------------------------------------------------------------------
-- Chatgroups
-- ---------------------------------------------------------------------
IF OBJECT_ID('dbo.Chatgroups', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Chatgroups (
        group_id    INT            IDENTITY(1,1) PRIMARY KEY,
        group_name  NVARCHAR(100)  NOT NULL,
        created_by  CHAR(6)        NOT NULL,
        created_at  DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT FK_Chatgroups_CreatedBy
            FOREIGN KEY (created_by) REFERENCES dbo.Users(user_id)
    );
END
GO

-- ---------------------------------------------------------------------
-- Messages
-- seq is the global, increasing server sequence number.
-- (sender_id, client_msg_id) is UNIQUE.
-- Exactly one of recipient_id / group_id must be set.
-- ---------------------------------------------------------------------
IF OBJECT_ID('dbo.Messages', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Messages (
        seq            BIGINT            IDENTITY(1,1) PRIMARY KEY,
        client_msg_id  UNIQUEIDENTIFIER  NOT NULL,
        sender_id      CHAR(6)           NOT NULL,
        recipient_id   CHAR(6)           NULL,
        group_id       INT               NULL,
        message_text   NVARCHAR(4000)    NOT NULL,
        msg_type       VARCHAR(20)       NOT NULL DEFAULT 'text',
        sent_at        DATETIME2(3)      NOT NULL DEFAULT SYSUTCDATETIME(),

        CONSTRAINT FK_Messages_Sender    FOREIGN KEY (sender_id)    REFERENCES dbo.Users(user_id),
        CONSTRAINT FK_Messages_Recipient FOREIGN KEY (recipient_id) REFERENCES dbo.Users(user_id),
        CONSTRAINT FK_Messages_Group     FOREIGN KEY (group_id)     REFERENCES dbo.Chatgroups(group_id),

        CONSTRAINT UQ_Messages_Sender_ClientMsg UNIQUE (sender_id, client_msg_id),

        CONSTRAINT CK_Messages_ExactlyOneTarget CHECK (
            (recipient_id IS NOT NULL AND group_id IS NULL)
            OR
            (recipient_id IS NULL AND group_id IS NOT NULL)
        ),
        CONSTRAINT CK_Messages_Type CHECK (msg_type IN ('text', 'system'))
    );
END
GO

-- ---------------------------------------------------------------------
-- ChatgroupMembers
-- ---------------------------------------------------------------------
IF OBJECT_ID('dbo.ChatgroupMembers', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.ChatgroupMembers (
        group_id   INT           NOT NULL,
        user_id    CHAR(6)       NOT NULL,
        joined_at  DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
        PRIMARY KEY (group_id, user_id),
        CONSTRAINT FK_Members_Group FOREIGN KEY (group_id) REFERENCES dbo.Chatgroups(group_id),
        CONSTRAINT FK_Members_User  FOREIGN KEY (user_id)  REFERENCES dbo.Users(user_id)
    );
END
GO


IF NOT EXISTS
(
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_Messages_Recipient_Seq'
      AND object_id = OBJECT_ID(N'dbo.Messages', N'U')
)
BEGIN
    CREATE INDEX IX_Messages_Recipient_Seq
        ON dbo.Messages (recipient_id, seq);
END;
GO

IF NOT EXISTS
(
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_Messages_Group_Seq'
      AND object_id = OBJECT_ID(N'dbo.Messages', N'U')
)
BEGIN
    CREATE INDEX IX_Messages_Group_Seq
        ON dbo.Messages (group_id, seq);
END;
GO

IF NOT EXISTS
(
    SELECT 1
    FROM sys.indexes
    WHERE name = N'IX_Messages_Sender_Seq'
      AND object_id = OBJECT_ID(N'dbo.Messages', N'U')
)
BEGIN
    CREATE INDEX IX_Messages_Sender_Seq
        ON dbo.Messages (sender_id, seq);
END;
GO