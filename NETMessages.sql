CREATE DATABASE NETMessages;
GO
USE NETMessages;
GO

CREATE PROCEDURE createAllTables
AS
BEGIN
	SET NOCOUNT ON;

	-- Make some kind of check for both username length and password length, make sure they are not too long or too short
	CREATE TABLE Users (
		user_id		  CHAR(6)		 PRIMARY KEY,
		username	  NVARCHAR(20)   NOT NULL UNIQUE,
		password_hash CHAR(64)		 NOT NULL,
		salt		  CHAR(32)		 NOT NULL,
		created_at    DATETIME       NOT NULL DEFAULT GETDATE()
	);

	-- Make some kind of check that makes sure either recepientID or groupID is null, can't have both be null or not null
	CREATE TABLE Messages (
		seq			    BIGINT				IDENTITY(1,1) PRIMARY KEY,
		client_msg_id   UNIQUEIDENTIFIER	NOT NULL,
		sender_id		INT					NOT NULL,
		recepient_id	INT					NULL,
		group_id		INT					NOT NULL,
		message_text	NVARCHAR(4000)		NOT NULL,
		msg_type		VARCHAR(20)			NOT NULL DEFAULT 'text',
		sent_at			DATETIME			NOT NULL DEFAULT GETDATE()
		FOREIGN KEY (sender_id) REFERENCES Users(user_id),
		FOREIGN KEY (recepient_id) REFERENCES Users(user_id),
		FOREIGN KEY (group_id) REFERENCES Chatgroups(group_id)
	);

	CREATE TABLE Chatgroups (
		group_id	  INT				IDENTITY(1,1) PRIMARY KEY,
		group_name    NVARCHAR(100)		NOT NULL,
		created_by    INT				NOT NULL,
		created_at    DATETIME			NOT NULL DEFAULT GETDATE()
		FOREIGN KEY (created_by) REFERENCES Users(user_id)
	);

	CREATE TABLE ChatgroupMembers (
		group_id	  INT			NOT NULL,
		user_id		  INT			NOT NULL,
		joined_at     DATETIME		NOT NULL DEFAULT GETDATE(),
		PRIMARY KEY (group_id, user_id),
		FOREIGN KEY (group_id) REFERENCES Chatgroups(group_id),
		FOREIGN KEY (user_id) REFERENCES Users(user_id)
	);
END;
GO